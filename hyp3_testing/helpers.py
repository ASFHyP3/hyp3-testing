import os
from contextlib import contextmanager
from glob import glob
from pathlib import Path
from zipfile import ZipFile

from hyp3_sdk import Batch, HyP3, Job
from hyp3_sdk.util import extract_zipped_product
from hyp3lib.fetch import download_file, write_credentials_to_netrc_file
from remotezip import RemoteZip


def freeze_job_parameters(job: Job) -> tuple:
    job_parameters = job.job_parameters
    frozen_parameters = []
    for key in sorted(job_parameters.keys()):
        value = job_parameters[key]
        if isinstance(value, list):
            value = tuple(value)
        if value is None:
            continue
        frozen_parameters.append((key, value))

    return tuple(frozen_parameters)


def sort_jobs_by_parameters(jobs: Batch) -> Batch:
    sorted_jobs = sorted(jobs, key=freeze_job_parameters)
    return Batch(sorted_jobs)


def get_jobs_in_environment(job_name: str, api: str, user_id: str | None = None) -> Batch:
    hyp3 = HyP3(api, os.environ.get('EARTHDATA_LOGIN_USER'), os.environ.get('EARTHDATA_LOGIN_PASSWORD'))
    jobs = hyp3.find_jobs(name=job_name, user_id=user_id)
    return sort_jobs_by_parameters(jobs)


def extract_zip_files(zip_files: list[Path]):
    for product_file in zip_files:
        with ZipFile(product_file) as zip_:
            zip_.extractall(path=product_file.parent)


def find_products(directory: Path, pattern: str = '*.zip') -> dict:
    products = {}
    for file in glob(str(directory / pattern)):
        file_split = Path(file).stem.split('_')
        file_base = '_'.join(file_split[:-1])
        products[file_base] = file_split[-1]
    return products


def _normalize_product_path(path: str, product_name: str) -> str:
    # The job hash can also occur in the acquisition date. Match the full product name instead.
    base, separator, _ = product_name.rpartition('_')
    normalized = f'{base}{separator}HASH'
    return '/'.join(
        part.replace(product_name, normalized, 1)
        if part == product_name or part.startswith((f'{product_name}_', f'{product_name}.'))
        else part
        for part in path.split('/')
    )


def find_files_in_products(main_dir: Path, develop_dir: Path, pattern: str = '*.tif') -> list[tuple[Path, Path]]:
    def index_files(directory: Path) -> dict[str, Path]:
        files = {}
        for filename in glob(str(directory / pattern)):
            path = Path(filename)
            relative_path = path.relative_to(directory.parent).as_posix()
            files[_normalize_product_path(relative_path, directory.name)] = path
        return files

    main_files = index_files(main_dir)
    develop_files = index_files(develop_dir)
    return [(main_files[key], develop_files[key]) for key in sorted(main_files.keys() & develop_files.keys())]


def clarify_xr_message(message: str, left: str = 'reference', right: str = 'secondary'):
    # Note: xarray refers to the left (L) and right (R) datasets, which we
    #       typically call reference (R) and secondary (S) datasets
    message = message.replace('Left', left.title())
    message = message.replace('left', left.lower())
    message = message.replace('Right', right.title())
    message = message.replace('right', right.lower())
    message = message.replace('\nR ', f'\n{right[0].upper()} ')
    message = message.replace('\nL ', f'\n\n{left[0].upper()} ')
    message = message.replace('\n\n\n', '\n\n')
    return message


def determine_product_files(job_instance):
    assert job_instance.succeeded(), 'Job must be successful to determine product files'
    product_archive = job_instance.files[0]['url']

    with RemoteZip(product_archive) as z:
        files = z.infolist()

    product_name = files[0].filename.rstrip('/')

    files_normalized = {_normalize_product_path(f.filename, product_name) for f in files if not f.is_dir()}

    return product_name, files_normalized


@contextmanager
def job_tifs(job_id, api, directory, keep=False):
    hyp3 = HyP3(api, os.environ.get('EARTHDATA_LOGIN_USER'), os.environ.get('EARTHDATA_LOGIN_PASSWORD'))
    job = hyp3.get_job_by_id(job_id)

    product_dir = directory / job.files[0]['filename'].replace('.zip', '')
    if not product_dir.exists():
        product_archive = job.download_files(directory)[0]
        product_dir = extract_zipped_product(product_archive)

    tif_paths = sorted(product_dir.glob('*.tif'))
    try:
        yield tif_paths
    finally:
        if not keep:
            for ff in product_dir.rglob('*'):
                ff.unlink()
            product_dir.rmdir()


@contextmanager
def archive_tifs(product_name, product_urls, directory, keep=False):
    write_credentials_to_netrc_file(os.environ.get('EARTHDATA_LOGIN_USER'), os.environ.get('EARTHDATA_LOGIN_PASSWORD'))
    product_dir = directory / product_name
    if not product_dir.exists():
        product_dir.mkdir(parents=True)
        [download_file(url, product_dir) for url in product_urls]
    tif_paths = sorted(product_dir.glob('*.tif'))
    try:
        yield tif_paths
    finally:
        if not keep:
            for ff in product_dir.rglob('*'):
                ff.unlink()
            product_dir.rmdir()
