import json

import pytest
import requests
from pyspark.sql import functions as F

from flights.bronze.holidays import fetch_holidays, years_between
from flights.bronze.kaggle import add_trace, read_csv
from flights.bronze.weather import estimated_weight, fetch_with_retries, request_params, top_origin_airports


class FakeResponse:
    def __init__(self, status_code, text="{}", url="https://ejemplo"):
        self.status_code = status_code
        self.text = text
        self.url = url

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


# --- Kaggle ---------------------------------------------------------------

def test_la_trazabilidad_agrega_archivo_momento_y_corrida(spark):
    df = spark.createDataFrame([("AA", "American Airlines Inc.")], "IATA_CODE string, AIRLINE string")

    row = add_trace(df, "lote-1", F.lit("/Volumes/x/bronze/kaggle/airlines.csv")).first()

    assert row.IATA_CODE == "AA"  # los datos no cambian
    assert row._source_file.endswith("airlines.csv")
    assert row._batch_id == "lote-1"
    assert row._ingested_at is not None


def test_el_csv_se_carga_como_texto_con_trazabilidad(spark, tmp_path):
    csv = tmp_path / "airlines.csv"
    csv.write_text("IATA_CODE,AIRLINE\nAA,American Airlines Inc.\nDL,Delta Air Lines Inc.\n")

    df = read_csv(spark, str(csv), "lote-1")
    try:
        assert df.count() == 2
    except Exception as e:  # noqa: BLE001
        if "DBFS_DISABLED" in str(e):
            pytest.skip("Databricks serverless no permite leer archivos del disco local; corre en una PC")
        raise
    assert dict(df.dtypes)["IATA_CODE"] == "string"  # Bronze no cambia tipos
    row = df.first()
    assert row._batch_id == "lote-1"
    assert row._source_file.endswith("airlines.csv")
    assert row._ingested_at is not None


# --- Feriados -------------------------------------------------------------

def test_years_between_abarca_todos_los_anios_del_rango():
    assert years_between("2015-01-01", "2015-12-31") == [2015]
    assert years_between("2014-06-01", "2016-02-01") == [2014, 2015, 2016]


def test_fetch_holidays_pide_un_anio_por_llamada():
    urls = []

    def fake_get(url, timeout):
        urls.append(url)
        return FakeResponse(200, text="[]")

    rows = fetch_holidays([2015, 2016], get=fake_get)

    assert [r[0] for r in rows] == [2015, 2016]
    assert urls[0].endswith("/2015/US")


def test_fetch_holidays_corta_si_la_api_falla():
    with pytest.raises(requests.HTTPError):
        fetch_holidays([2015], get=lambda url, timeout: FakeResponse(500))


# --- Clima ----------------------------------------------------------------

def test_top_origin_airports_ordena_por_vuelos_y_descarta_sin_coordenadas(spark):
    flights = spark.createDataFrame(
        [("ATL",)] * 3 + [("ORD",)] * 2 + [("ECP",)] * 5 + [("DEN",)] * 2, "ORIGIN_AIRPORT string"
    )
    airports = spark.createDataFrame(
        [("ATL", "33.6", "-84.4"), ("ORD", "41.9", "-87.9"), ("DEN", "39.8", "-104.6"), ("ECP", None, None)],
        "IATA_CODE string, LATITUDE string, LONGITUDE string",
    )

    top = [r.IATA_CODE for r in top_origin_airports(flights, airports, 2).collect()]

    # ECP tiene más vuelos pero no tiene coordenadas; DEN y ORD empatan y gana el primero alfabético.
    assert top == ["ATL", "DEN"]


def test_estimated_weight_de_un_anio_para_50_aeropuertos():
    # 50 aeropuertos × (365 / 14) × (6 / 10) ≈ 782 de 10.000
    assert round(estimated_weight(50, "2015-01-01", "2015-12-31")) == 782


def test_request_params_pide_hora_local_y_las_seis_variables():
    params = request_params(33.6, -84.4, "2015-01-01", "2015-12-31")

    assert params["timezone"] == "auto"
    assert len(params["hourly"].split(",")) == 6


def test_fetch_with_retries_espera_y_reintenta_si_hay_demasiadas_llamadas():
    responses = [FakeResponse(429), FakeResponse(503), FakeResponse(200, text=json.dumps({"ok": 1}))]
    waits = []

    r = fetch_with_retries({}, get=lambda url, params, timeout: responses.pop(0), sleep=waits.append)

    assert r.status_code == 200
    assert waits == [5, 10]


def test_fetch_with_retries_corta_despues_del_ultimo_intento():
    waits = []
    with pytest.raises(requests.HTTPError):
        fetch_with_retries({}, get=lambda url, params, timeout: FakeResponse(429), sleep=waits.append, retries=3)
    assert waits == [5, 10, 20]


def test_fetch_with_retries_no_reintenta_errores_del_pedido():
    waits = []
    with pytest.raises(requests.HTTPError):
        fetch_with_retries({}, get=lambda url, params, timeout: FakeResponse(400), sleep=waits.append)
    assert waits == []
