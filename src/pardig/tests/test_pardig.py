"""Testes do baixar_pardig.py que nao dependem de rede."""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import baixar_pardig as P


def taxa(valores, inicio="2020-01-01 00:00", lat=(-22.9,), lon=(-43.2,)):
    """Serie de taxas (m/h) de 15 em 15 min, igual ao PARDIG."""
    t = pd.date_range(inicio, periods=len(valores), freq="15min")
    v = np.asarray(valores, dtype="float32")[:, None, None] * np.ones(
        (1, len(lat), len(lon))
    )
    return xr.DataArray(
        v,
        coords={"time": t, "latitude": list(lat), "longitude": list(lon)},
        dims=("time", "latitude", "longitude"),
    )


# ------------------------------------------------------------------ recorte
def test_recorte_padrao_cobre_os_pixels_do_era5_com_22_x_28_pontos():
    i0, i1, j0, j1 = P.Recorte(*P.RECORTE_PADRAO).indices()
    assert (i1 - i0 + 1, j1 - j0 + 1) == (22, 28)
    assert round(i0 * P.RES - 90, 4) == -23.8 and round(i1 * P.RES - 90, 4) == -21.7
    assert round(j0 * P.RES - 360, 4) == -45.1 and round(j1 * P.RES - 360, 4) == -42.4


def test_blocos_cobrem_o_recorte_sem_sobrar_nem_repetir_ponto():
    rec = P.Recorte(*P.RECORTE_PADRAO)
    i0, i1, j0, j1 = rec.indices()
    pontos = set()
    for b in P.blocos(rec):
        assert b.lat.start // P.BLOCO == b.bi == (b.lat.stop - 1) // P.BLOCO
        assert b.lon.start // P.BLOCO == b.bj == (b.lon.stop - 1) // P.BLOCO
        novos = {
            (i, j)
            for i in range(b.lat.start, b.lat.stop)
            for j in range(b.lon.start, b.lon.stop)
        }
        assert not pontos & novos
        pontos |= novos
    assert pontos == {(i, j) for i in range(i0, i1 + 1) for j in range(j0, j1 + 1)}


def test_um_ponto_so_vira_um_bloco():
    bs = P.blocos(P.Recorte(-22.9, -22.9, -43.2, -43.2))
    assert len(bs) == 1 and bs[0].lat.stop - bs[0].lat.start == 1


@pytest.mark.parametrize(
    "args", [(-23, -22, -44, -43), (-22, -23, -43, -44), (-22, -23, -1, 1)]
)
def test_recorte_invalido_e_recusado(args):
    with pytest.raises(ValueError):
        P.Recorte(*args)


# ------------------------------------------------------------ chuva horaria
def test_hora_que_termina_em_hh00_soma_as_4_taxas_vezes_um_quarto():
    # 00:15..01:00 a 4 mm/h -> 1 mm em cada quarto de hora -> 4 mm na hora 01:00
    h = P.chuva_horaria(taxa([0, 0.004, 0.004, 0.004, 0.004, 0, 0, 0, 0]))
    s = h.isel(latitude=0, longitude=0).to_series()
    assert np.isnan(s[pd.Timestamp("2020-01-01 00:00")])  # faltam 23:15..23:45
    assert s[pd.Timestamp("2020-01-01 01:00")] == pytest.approx(4.0)
    assert s[pd.Timestamp("2020-01-01 02:00")] == pytest.approx(0.0)
    assert h.dims[0] == "valid_time"


def test_passo_faltando_deixa_a_hora_nan_em_vez_de_somar_errado():
    t = taxa([0.004] * 9)
    t = t.drop_isel(time=6)  # some 01:30
    s = P.chuva_horaria(t).isel(latitude=0, longitude=0).to_series()
    assert s[pd.Timestamp("2020-01-01 01:00")] == pytest.approx(4.0)
    assert np.isnan(s[pd.Timestamp("2020-01-01 02:00")])


# ------------------------------------------------------------- grade do ERA5
def test_media_na_grade_do_era5_usa_os_pontos_dentro_de_cada_pixel():
    lat = np.round(np.arange(-21.7, -23.85, -0.1), 4)
    lon = np.round(np.arange(-45.1, -42.35, 0.1), 4)
    v = np.add.outer(lat * 100, lon)[None, :, :]
    da = xr.DataArray(
        v,
        coords={
            "valid_time": [pd.Timestamp("2020-01-01")],
            "latitude": lat,
            "longitude": lon,
        },
        dims=("valid_time", "latitude", "longitude"),
    )
    g = P.media_grade_era5(da)
    assert g.sizes["latitude"] == 9 and g.sizes["longitude"] == 11
    caixa = da.sel(latitude=slice(-22.875, -23.125), longitude=slice(-43.375, -43.125))
    assert caixa.sizes["latitude"] * caixa.sizes["longitude"] == 6
    esperado = float(caixa.mean())
    assert float(g.sel(latitude=-23.0, longitude=-43.25).squeeze()) == pytest.approx(
        esperado
    )


# ------------------------------------------------------------------- meses
def test_mes_segue_as_horas_dos_arquivos_do_era5():
    h = P.horas_do_mes(2020, 2)
    assert h[0] == pd.Timestamp("2020-02-01 00:00") and h[-1] == pd.Timestamp(
        "2020-02-29 23:00"
    )


def test_meses_filtrados_por_ano_e_mes():
    t = pd.date_range("2016-01-01 08:00", "2017-03-31 23:00", freq="h")
    assert P.meses_do_periodo(t)[0] == (2016, 1) and P.meses_do_periodo(t)[-1] == (
        2017,
        3,
    )
    assert P.meses_do_periodo(t, anos=[2017], meses=[1, 2]) == [(2017, 1), (2017, 2)]


def test_validacao_recusa_bloco_vazio_e_passo_errado():
    vazio = taxa([np.nan] * 4)
    assert any("vazio" in e for e in P.validar_bloco(vazio))
    torto = taxa([0.0] * 4).isel(time=[0, 1, 3])
    assert any("15 min" in e for e in P.validar_bloco(torto))
    assert P.validar_bloco(taxa([0.0] * 4)) == []


def test_mudar_o_recorte_na_mesma_pasta_e_barrado(tmp_path):
    P.conferir_recorte(tmp_path, P.Recorte(*P.RECORTE_PADRAO))
    P.conferir_recorte(tmp_path, P.Recorte(*P.RECORTE_PADRAO))  # mesmo recorte: ok
    with pytest.raises(SystemExit):
        P.conferir_recorte(tmp_path, P.Recorte(-22, -23, -44, -43))


def test_pasta_padrao_segue_atmoseer_data_dir(monkeypatch, tmp_path):
    monkeypatch.delenv("PARDIG_RAIZ", raising=False)
    monkeypatch.setenv("ATMOSEER_DATA_DIR", str(tmp_path))
    assert P.raiz_padrao() == (tmp_path / "pardig").resolve()
    monkeypatch.delenv("ATMOSEER_DATA_DIR")
    assert P.raiz_padrao() == Path("data/pardig").resolve()
    monkeypatch.setenv("PARDIG_RAIZ", str(tmp_path / "outra"))
    assert P.raiz_padrao() == (tmp_path / "outra").resolve()
