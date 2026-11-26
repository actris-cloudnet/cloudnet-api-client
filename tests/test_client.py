import dataclasses
import datetime
import os
import shutil
from pathlib import Path
from typing import NamedTuple
from uuid import UUID

import netCDF4
import pytest
import requests

from cloudnet_api_client import APIClient
from cloudnet_api_client.containers import (
    ExtendedInstrument,
    ExtendedProduct,
    Instrument,
    MeanLocation,
    Model,
    Product,
    ProductMetadata,
    RawLocation,
    RawMetadata,
    Site,
    VersionMetadata,
)
from cloudnet_api_client.utils import CloudnetAPIError, md5sum, sha256sum

# Product file UUIDs (submitted by the files_product fixture).
CLASSIFICATION_UUID = "8dcc865c-6920-49ce-a627-de045ec896e8"
PARSIVEL_UUID = "ab872770-9136-4e61-8958-31e62abdfb1b"
ECMWF_OPEN_UUID = "277d54f0-d376-4448-a784-f1c8b819b46a"

# Raw file instrument PIDs (submitted by the files_raw fixture).
BUCHAREST_CHM15K_PID = "https://hdl.handle.net/21.12132/3.c60c931fac9d43f0"
GRANADA_CHM15K_PID = "https://hdl.handle.net/21.12132/3.77a75f3b32294855"
JUELICH_WST_PID = "https://hdl.handle.net/21.12132/3.726b3b29de1949cc"


class RawFile(NamedTuple):
    filename: str
    site: str
    instrument: str
    date: str
    pid: str


class RawModelFile(NamedTuple):
    filename: str
    site: str
    model: str
    date: str


class File(NamedTuple):
    filename: str
    volatile: bool
    legacy: bool = False
    model: str | None = None


@pytest.fixture(scope="session")
def backend_url() -> str:
    return os.getenv("BACKEND_URL", "http://localhost:3000")


@pytest.fixture(scope="session")
def client(backend_url) -> APIClient:
    return APIClient(base_url=f"{backend_url}/api/")


@pytest.fixture(scope="session")
def data_path() -> Path:
    return Path(__file__).parent / "data"


@pytest.fixture(scope="session")
def files_raw() -> list[RawFile | RawModelFile]:
    return [
        RawFile(
            filename="20250801_Magurele_CHM170137_000.nc",
            site="bucharest",
            instrument="chm15k",
            date="2025-08-01",
            pid=BUCHAREST_CHM15K_PID,
        ),
        RawFile(
            filename="20250808_Granada_CHM170119_0045_000.nc",
            site="granada",
            instrument="chm15k",
            date="2025-08-08",
            pid=GRANADA_CHM15K_PID,
        ),
        RawFile(
            filename="20250803_JOYCE_WST_01m.dat",
            site="juelich",
            instrument="weather-station",
            date="2025-08-01",
            pid=JUELICH_WST_PID,
        ),
        RawModelFile(
            filename="20250822_leipzig-lim_ecmwf-open.nc",
            site="leipzig-lim",
            model="ecmwf-open",
            date="2025-08-22",
        ),
    ]


@pytest.fixture(scope="session")
def files_product() -> list[File]:
    return [
        File("20250814_bucharest_classification.nc", volatile=True),
        File("20250808_hyytiala_iwc-Z-T-method.nc", volatile=False),
        File("20140205_hyytiala_classification.nc", volatile=False, legacy=True),
        File("20250821_limassol_parsivel_41582c49.nc", volatile=False),
        File("20250822_leipzig-lim_ecmwf-open.nc", volatile=True),
        File("20250711_kenttarova_l3-cf_ecmwf.nc", volatile=True, model="ecmwf"),
        File(
            "20250711_kenttarova_l3-cf_era5-1-12.nc", volatile=True, model="era5-1-12"
        ),
        File(
            "20250711_kenttarova_l3-cf_era5-7-18.nc", volatile=True, model="era5-7-18"
        ),
    ]


@pytest.fixture(scope="session", autouse=True)
def submit_raw_files(backend_url, data_path, files_raw):
    for file_meta in files_raw:
        _submit_raw_file(backend_url, data_path, file_meta)


@pytest.fixture(scope="session", autouse=True)
def submit_product_files(backend_url: str, data_path: Path, files_product: list[File]):
    for file_meta in files_product:
        _submit_product_file(backend_url, data_path, file_meta)


class TestSites:
    def test_sites_route(self, client: APIClient):
        sites = client.sites()
        assert len(sites) > 5
        assert isinstance(sites[0], Site)

    def test_sites_route_with_filter_cloudnet(self, client: APIClient):
        sites = client.sites(type="cloudnet")
        assert all("cloudnet" in site.type for site in sites)

    def test_sites_route_with_filter_hidden(self, client: APIClient):
        sites = client.sites(type="hidden")
        assert all("hidden" in site.type for site in sites)
        assert all("cloudnet" not in site.type for site in sites)

    def test_sites_route_with_invalid_input_1(self, client: APIClient):
        with pytest.raises(ValueError):
            client.sites(type="xxx")  # type: ignore

    def test_sites_route_with_invalid_input_2(self, client: APIClient):
        with pytest.raises(TypeError):
            client.sites(type=32)  # type: ignore

    def test_site_route(self, client: APIClient):
        site = client.site("bucharest")
        assert isinstance(site, Site)
        assert site.labelling_status == "initially-accepted"

    def test_moving_site_mean_location(self, client: APIClient):
        location = client.moving_site_mean_location("boaty", "2022-01-01")
        assert isinstance(location, MeanLocation)
        assert location.time == datetime.date(2022, 1, 1)
        assert round(location.latitude) == 60
        assert round(location.longitude) == 25

    def test_moving_site_locations(self, client: APIClient):
        locations = client.moving_site_locations("boaty", "2022-01-01")
        assert isinstance(locations, list)
        assert all(isinstance(loc, RawLocation) for loc in locations)
        assert all(loc.time.date().isoformat() == "2022-01-01" for loc in locations)

    def test_invalid_site_id(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.site("invalid-site-id")

    def test_sites_are_hashable(self, client: APIClient):
        sites = client.sites()
        for site in sites:
            hash(site)

    def test_site_is_hashable(self, client: APIClient):
        site = client.site("bucharest")
        hash(site)


class TestProducts:
    def test_products_route(self, client: APIClient):
        products = client.products()
        assert len(products) > 5
        assert isinstance(products[0], Product)
        assert not isinstance(products[0], ExtendedProduct)
        assert isinstance(products[0].type, frozenset)

    def test_products_route_with_type_filter(self, client: APIClient):
        products = client.products("instrument")
        assert len(products) > 5
        assert all(product.type == {"instrument"} for product in products)

    def test_products_route_with_type_filter_combo(self, client: APIClient):
        products = client.products(["instrument", "geophysical"])
        assert len(products) > 5
        assert all(
            product.type in [{"instrument"}, {"geophysical"}] for product in products
        )

    def test_product_route_with_invalid_input_1(self, client: APIClient):
        with pytest.raises(ValueError):
            client.products(type="xxx")  # type: ignore

    def test_product_route_with_invalid_input_2(self, client: APIClient):
        with pytest.raises(TypeError):
            client.products(type=32)  # type: ignore

    def test_product_route_with_categorize(self, client: APIClient):
        product = client.product("categorize")
        assert isinstance(product, ExtendedProduct)
        assert product.source_instrument_ids == set()
        for prod in ("classification", "iwc", "lwc"):
            assert product.derived_product_ids is not None
            assert prod in product.derived_product_ids
        for prod in ("radar", "lidar", "mwr"):
            assert product.source_product_ids is not None
            assert prod in product.source_product_ids
        assert isinstance(product.type, frozenset)
        assert isinstance(product.source_instrument_ids, frozenset)
        assert isinstance(product.source_product_ids, frozenset)
        assert isinstance(product.derived_product_ids, frozenset)

    def test_product_route_with_radar(self, client: APIClient):
        product = client.product("radar")
        assert isinstance(product, ExtendedProduct)
        assert product.derived_product_ids is not None
        assert "categorize" in product.derived_product_ids
        assert product.source_product_ids == set()
        assert product.source_instrument_ids is not None
        for instr in ("basta", "rpg-fmcw-94", "mira-35"):
            assert instr in product.source_instrument_ids

    def test_product_route_with_invalid_input(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.product("invalid-product-id")

    def test_products_are_hashable(self, client: APIClient):
        products = client.products()
        for product in products:
            hash(product)

    def test_product_is_hashable(self, client: APIClient):
        product = client.product("categorize")
        hash(product)


class TestModels:
    def test_models_route(self, client: APIClient):
        models = client.models()
        assert len(models) > 5
        assert isinstance(models[0], Model)

    def test_model_route(self, client: APIClient):
        model = client.model("arpege-12-23")
        assert isinstance(model, Model)
        assert model.forecast_start is not None

    def test_model_route_with_invalid_input(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.model("invalid-model-id")

    def test_models_are_hashable(self, client: APIClient):
        models = client.models()
        for model in models:
            hash(model)

    def test_model_is_hashable(self, client: APIClient):
        model = client.model("arpege-12-23")
        hash(model)


class TestInstruments:
    def test_instruments_route(self, client: APIClient):
        instruments = client.instruments()
        assert len(instruments) > 50
        assert isinstance(instruments[0], Instrument)

    def test_instrument_route(self, client: APIClient):
        instrument = client.instrument("12da536f-0d07-41ea-9ced-f6cdeb97198b")
        assert isinstance(instrument, ExtendedInstrument)
        assert instrument.instrument_id == "hatpro"

    def test_derived_product_ids(self, client: APIClient):
        instrument = client.instrument("12da536f-0d07-41ea-9ced-f6cdeb97198b")
        for prod in ("mwr", "mwr-l1c"):
            assert prod in instrument.derived_product_ids

    def test_owners_is_tuple(self, client: APIClient):
        instrument = client.instrument("12da536f-0d07-41ea-9ced-f6cdeb97198b")
        assert isinstance(instrument.owners, tuple)

    def test_instrument_route_with_invalid_input(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.instrument("invalid-instrument-id")

    def test_instruments_are_hashable(self, client: APIClient):
        instruments = client.instruments()
        for instrument in instruments:
            hash(instrument)

    def test_instrument_is_hashable(self, client: APIClient):
        instrument = client.instrument("12da536f-0d07-41ea-9ced-f6cdeb97198b")
        hash(instrument)


class TestProductFiles:
    def test_file_route_with_geophysical_product(self, client: APIClient):
        meta = client.file(CLASSIFICATION_UUID)
        assert isinstance(meta, ProductMetadata)
        assert str(meta.uuid) == CLASSIFICATION_UUID
        assert meta.instrument is None
        assert meta.model is None
        assert meta.product.id == "classification"

    def test_file_route_with_instrument_product(self, client: APIClient):
        meta = client.file(PARSIVEL_UUID)
        assert meta.model is None
        assert isinstance(meta.instrument, Instrument)
        assert meta.instrument.instrument_id == "parsivel"

    def test_file_route_with_model_product(self, client: APIClient):
        meta = client.file(ECMWF_OPEN_UUID)
        assert meta.instrument is None
        assert isinstance(meta.model, Model)
        assert meta.model.id == "ecmwf-open"

    def test_versions_route(self, client: APIClient):
        meta = client.versions(CLASSIFICATION_UUID)
        assert len(meta) == 1
        assert isinstance(meta[0], VersionMetadata)
        assert str(meta[0].uuid) == CLASSIFICATION_UUID

    def test_product_option(self, client: APIClient):
        meta = client.files(site_id="hyytiala", product_id="iwc")
        assert len(meta) == 1

    def test_show_legacy_option(self, client: APIClient):
        meta = client.files(site_id="hyytiala", date="2014-02-05")
        assert len(meta) == 0
        meta = client.files(site_id="hyytiala", date="2014-02-05", show_legacy=True)
        assert len(meta) == 1

    def test_model_search(self, client: APIClient):
        meta = client.files(model_id="ecmwf-open")
        assert len(meta) == 1

    def test_instrument_search(self, client: APIClient):
        meta = client.files(instrument_id="parsivel")
        assert len(meta) == 1

    def test_model_filter_on_l3_product(self, client: APIClient):
        models = ("ecmwf", "era5-1-12", "era5-7-18")
        all_l3 = client.files(site_id="kenttarova", product_id="l3-cf")
        assert {m.model.id for m in all_l3 if m.model} == set(models)
        for model_id in models:
            meta = client.files(
                site_id="kenttarova", product_id="l3-cf", model_id=model_id
            )
            assert len(meta) == 1
            assert meta[0].model is not None
            assert meta[0].model.id == model_id
        no_match = client.files(
            site_id="kenttarova", product_id="l3-cf", model_id="ecmwf-open"
        )
        assert len(no_match) == 0

    def test_files_route_with_invalid_input(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.files(site_id="invalid-site")

    def test_file_is_hashable(self, client: APIClient):
        meta = client.file(CLASSIFICATION_UUID)
        hash(meta)


class TestRawFiles:
    def test_filter_by_site_and_date(self, client: APIClient):
        meta = client.raw_files(site_id="bucharest", date="2025-08-01")
        assert len(meta) == 1
        assert isinstance(meta[0], RawMetadata)
        assert isinstance(meta[0].tags, frozenset)

    def test_filter_by_date_only(self, client: APIClient):
        meta = client.raw_files(date="2025-08-08")
        assert len(meta) == 1

    def test_filter_by_instrument_pid(self, client: APIClient):
        meta = client.raw_files(instrument_pid=GRANADA_CHM15K_PID)
        assert len(meta) == 1

    def test_filter_by_instrument_pid_no_match(self, client: APIClient):
        meta = client.raw_files(instrument_pid=GRANADA_CHM15K_PID, date="2022-01-01")
        assert len(meta) == 0

    def test_filter_by_date_range_from(self, client: APIClient):
        meta = client.raw_files(date_from="2025-08-01")
        assert len(meta) == 3

    def test_filter_by_date_range_inclusive(self, client: APIClient):
        meta = client.raw_files(date_from="2025-08-01", date_to="2025-08-08")
        assert len(meta) == 3

    def test_filter_by_date_range_exclusive(self, client: APIClient):
        meta = client.raw_files(date_from="2025-08-01", date_to="2025-08-07")
        assert len(meta) == 2

    def test_filter_by_filename_prefix(self, client: APIClient):
        meta = client.raw_files(filename_prefix="20250801")
        assert len(meta) == 1

    def test_filter_by_filename_suffix(self, client: APIClient):
        meta = client.raw_files(filename_suffix="000.nc")
        assert len(meta) == 3

    def test_filter_by_instrument_id(self, client: APIClient):
        meta = client.raw_files(instrument_id="weather-station")
        assert len(meta) == 1

    def test_instrument_id_vs_pid_exclusivity(self, client: APIClient):
        meta1 = client.raw_files(instrument_id="chm15k")
        meta2 = client.raw_files(instrument_pid=BUCHAREST_CHM15K_PID)
        assert len(meta1) > 1  # Multiple chm15k files
        assert len(meta2) == 1  # Specific PID

    def test_malformed_pid(self, client: APIClient):
        meta = client.raw_files(instrument_pid="not-a-valid-pid")
        assert len(meta) == 0

    def test_raw_files_route_with_invalid_input(self, client: APIClient):
        with pytest.raises(CloudnetAPIError):
            client.raw_files(site_id="invalid-site")

    def test_raw_files_are_hashable(self, client: APIClient):
        meta = client.raw_files(date_from="2025-08-01", date_to="2025-08-08")
        for m in meta:
            hash(m)

    def test_raw_model_files(self, client: APIClient):
        meta = client.raw_model_files(site_id="leipzig-lim")
        assert len(meta) == 1


class TestDateParameterHandling:
    """Test various date parameter formats and edge cases."""

    def test_date_string_formats(self, client: APIClient):
        meta1 = client.raw_files(date="2025-08-01")
        meta2 = client.raw_files(date="2025-8-1")
        assert len(meta1) == len(meta2)

    def test_date_object_parameter(self, client: APIClient):
        date_obj = datetime.date(2025, 8, 1)
        meta = client.raw_files(date=date_obj)
        assert len(meta) >= 0

    def test_datetime_parameter(self, client: APIClient):
        datetime_obj = datetime.datetime(2025, 8, 1, 12, 30)
        meta = client.raw_files(updated_at=datetime_obj)
        assert len(meta) >= 0

    def test_invalid_date_format(self, client: APIClient):
        with pytest.raises(ValueError):
            client.raw_files(date="invalid-date")

    def test_date_range_validation(self, client: APIClient):
        # date_from > date_to should return empty results
        meta = client.raw_files(date_from="2025-08-10", date_to="2025-08-01")
        assert len(meta) == 0


class TestDownloadingFunctionality:
    def test_downloading(self, client: APIClient, tmp_path: Path):
        meta = client.raw_files(date_from="2025-08-01")
        assert len(meta) == 3
        paths = client.download(meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 3
        for path in paths:
            assert path.exists()

    def test_download_with_custom_directory(self, client: APIClient, tmp_path: Path):
        meta = client.raw_files(date="2025-08-01", site_id="bucharest")
        custom_dir = tmp_path / "custom" / "nested"
        paths = client.download(meta, output_directory=custom_dir, progress=False)
        assert len(paths) == 1
        assert paths[0].parent == custom_dir
        assert paths[0].exists()

    def test_download_existing_file_skip(self, client: APIClient, tmp_path: Path):
        meta = client.raw_files(date="2025-08-01", site_id="bucharest")
        paths1 = client.download(meta, output_directory=tmp_path, progress=False)
        original_size = paths1[0].stat().st_size
        paths2 = client.download(meta, output_directory=tmp_path, progress=False)
        assert paths1 == paths2
        assert paths2[0].stat().st_size == original_size

    def test_downloading_single_metadata(self, client: APIClient, tmp_path: Path):
        meta = client.file(PARSIVEL_UUID)
        paths = client.download(meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 1
        assert paths[0].exists()

    def test_downloading_single_metadata_II(self, client: APIClient, tmp_path: Path):
        meta = client.raw_files(date_from="2025-08-01")
        assert len(meta) == 3
        paths = client.download(meta[0], output_directory=tmp_path, progress=False)
        assert len(paths) == 1

    async def test_async_download(self, client: APIClient, tmp_path: Path):
        meta = client.raw_files(date_from="2025-08-01")
        assert len(meta) == 3
        paths = await client.adownload(meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 3
        for path in paths:
            assert path.exists()

    def test_download_with_invalid_checksum_product(
        self, client: APIClient, tmp_path: Path
    ):
        valid_meta = client.file(CLASSIFICATION_UUID)
        invalid_meta_dict = dataclasses.asdict(valid_meta)
        invalid_meta_dict["checksum"] = "a" * 64  # Invalid SHA256
        invalid_meta = type(valid_meta)(**invalid_meta_dict)
        paths = client.download(invalid_meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 1
        assert paths[0].exists()
        assert sha256sum(paths[0]) == valid_meta.checksum

    def test_download_with_invalid_checksum_raw_file(
        self, client: APIClient, tmp_path: Path
    ):
        meta = client.raw_files(date="2025-08-01", site_id="bucharest")
        assert len(meta) == 1
        valid_meta = meta[0]
        invalid_meta_dict = dataclasses.asdict(valid_meta)
        invalid_meta_dict["checksum"] = "a" * 32  # Invalid MD5
        invalid_meta = type(valid_meta)(**invalid_meta_dict)
        paths = client.download(invalid_meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 1
        assert paths[0].exists()
        assert md5sum(paths[0]) == valid_meta.checksum

    def test_download_with_invalid_checksum_raw_model_file(
        self, client: APIClient, tmp_path: Path
    ):
        meta = client.raw_model_files(
            site_id="leipzig-lim",
            model_id="ecmwf-open",
            date="2025-08-22",
        )
        valid_meta = meta[0]
        invalid_meta_dict = dataclasses.asdict(valid_meta)
        invalid_meta_dict["checksum"] = "a" * 32  # Invalid MD5
        invalid_meta = type(valid_meta)(**invalid_meta_dict)
        paths = client.download(invalid_meta, output_directory=tmp_path, progress=False)
        assert len(paths) == 1
        assert paths[0].exists()
        assert md5sum(paths[0]) == valid_meta.checksum


class TestFilterCombinations:
    def test_multiple_filters_combined(self, client: APIClient):
        meta = client.raw_files(
            site_id="bucharest",
            instrument_id="chm15k",
            date_from="2025-08-01",
            date_to="2025-08-01",
        )
        assert len(meta) == 1
        assert meta[0].site.id == "bucharest"

    def test_contradictory_filters(self, client: APIClient):
        meta = client.raw_files(site_id="bucharest", instrument_id="weather-station")
        assert len(meta) == 0

    def test_partial_filename_matches(self, client: APIClient):
        meta = client.raw_files(filename_prefix="202508", filename_suffix=".nc")
        assert len(meta) == 2


class TestSubmit:
    def test_submit_new_file(self, client: APIClient, data_path: Path, tmp_path: Path):
        file_path = tmp_path / "20250903_JOYCE_WST_01m.dat"
        shutil.copy(data_path / "20250803_JOYCE_WST_01m.dat", file_path)
        with file_path.open("ab") as f:
            f.write(b"\n")
        client.submit(
            file_path,
            measurement_date="2025-09-03",
            instrument_id="weather-station",
            instrument_pid=JUELICH_WST_PID,
            site_id="juelich",
            username="admin",
            password="admin",
        )
        meta = client.raw_files(site_id="juelich", date="2025-09-03")
        assert len(meta) == 1
        assert meta[0].filename == file_path.name
        assert meta[0].instrument.instrument_id == "weather-station"

    def test_submit_existing_file_is_noop(self, client: APIClient, data_path: Path):
        # This file was already submitted by the submit_raw_files fixture,
        # so the server responds 409 and the data upload must be skipped.
        client.submit(
            data_path / "20250801_Magurele_CHM170137_000.nc",
            measurement_date="2025-08-01",
            instrument_id="chm15k",
            instrument_pid=BUCHAREST_CHM15K_PID,
            site_id="bucharest",
            username="admin",
            password="admin",
        )
        meta = client.raw_files(site_id="bucharest", date="2025-08-01")
        assert len(meta) == 1

    def test_submit_with_invalid_credentials(
        self, client: APIClient, data_path: Path, tmp_path: Path
    ):
        file_path = tmp_path / "20250904_JOYCE_WST_01m.dat"
        shutil.copy(data_path / "20250803_JOYCE_WST_01m.dat", file_path)
        with pytest.raises(CloudnetAPIError):
            client.submit(
                file_path,
                measurement_date="2025-09-04",
                instrument_id="weather-station",
                instrument_pid=JUELICH_WST_PID,
                site_id="juelich",
                username="admin",
                password="wrong-password",
            )


def test_get_instrument_derived_products(client: APIClient):
    assert client.instrument_derived_products("hatpro") == {"mwr", "mwr-l1c"}
    assert client.instrument_derived_products("pluvio") == {"rain-gauge"}
    assert client.instrument_derived_products("parsivel") == {"disdrometer"}


def _submit_product_file(backend_url: str, data_path: Path, meta: File):
    _date, site_id, product, *_rest = meta.filename.removesuffix(".nc").split("_")
    full_path = data_path / meta.filename
    headers = {"content-md5": md5sum(full_path, is_base64=True)}
    bucket = f"cloudnet-product{'-volatile' if meta.volatile else ''}"
    url = f"http://localhost:5900/{bucket}/{meta.filename}"
    with open(full_path, "rb") as f:
        res = requests.put(url, data=f, auth=("test", "test"), headers=headers)
        res.raise_for_status()
        file_info = {
            "version": res.json().get("version", ""),
            "size": int(res.json()["size"]),
        }
    with netCDF4.Dataset(full_path, "r") as nc:
        year, month, day = str(nc.year), str(nc.month).zfill(2), str(nc.day).zfill(2)
        payload = {
            "product": getattr(nc, "cloudnet_file_type", product),
            "site": site_id,
            "measurementDate": f"{year}-{month}-{day}",
            "format": "HDF5 (NetCDF4)",
            "checksum": sha256sum(full_path),
            "volatile": meta.volatile,
            "legacy": meta.legacy,
            "uuid": str(UUID(nc.file_uuid)),
            "pid": getattr(nc, "pid", ""),
            "instrumentPid": getattr(nc, "instrument_pid", None),
            "s3key": None,
            **file_info,
        }
        if payload["product"] == "model":
            payload["model"] = product
        else:
            payload["model"] = meta.model
    url = f"{backend_url}/files/{meta.filename}"
    res = requests.put(url, json=payload)
    if res.status_code == 403:
        return
    res.raise_for_status()


def _submit_raw_file(backend_url: str, data_path: Path, meta: RawFile | RawModelFile):
    auth = ("admin", "admin")
    file_path = data_path / meta.filename
    checksum = md5sum(file_path)
    metadata = {
        "filename": meta.filename,
        "checksum": checksum,
        "site": meta.site,
        "measurementDate": meta.date,
    }
    if isinstance(meta, RawFile):
        endpoint = "upload"
        metadata["instrument"] = meta.instrument
        metadata["instrumentPid"] = meta.pid
    elif isinstance(meta, RawModelFile):
        endpoint = "model-upload"
        metadata["model"] = meta.model
    else:
        msg = "Invalid meta"
        raise ValueError(msg)
    res = requests.post(f"{backend_url}/{endpoint}/metadata/", json=metadata, auth=auth)
    if res.status_code == 409:
        return
    res.raise_for_status()
    with open(file_path, "rb") as f:
        res = requests.put(
            f"{backend_url}/{endpoint}/data/{checksum}", data=f, auth=auth
        )
        res.raise_for_status()
