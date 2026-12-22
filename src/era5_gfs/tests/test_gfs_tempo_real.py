"""Testes do baixar_gfs_tempo_real.py sem rede (Herbie e download substituidos)."""
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import baixar_gfs as G               # noqa: E402
import baixar_gfs_tempo_real as T    # noqa: E402

TP = next(v for v in G.CATALOGO if v.curto == "tp")
T_PRESS = next(v for v in G.CATALOGO if v.curto == "t" and v.conjunto == "pressure")


def campos_falsos(rodada, prazos, vars_):
    """O que G.ler_rodada devolveria: um campo por (variavel, hora valida)."""
    saida = {}
    for v in vars_:
        forma = (len(G.C.NIVEIS), 9, 11) if v.conjunto == "pressure" else (9, 11)
        for p in prazos:
            h = (pd.Timestamp(rodada) + pd.Timedelta(hours=p)).isoformat()
            saida[(v.curto, v.conjunto, h)] = np.full(forma, p * 1e-3, dtype="float32")
    return saida


@pytest.fixture
def sem_rede(monkeypatch):
    chamadas = []

    def ler_rodada(rodada, prazos, chaves, tmp):
        cat = {f"{v.conjunto}|{v.curto}": v for v in G.CATALOGO}
        chamadas.append(rodada)
        return {"campos": campos_falsos(rodada, prazos, [cat[k] for k in chaves]), "erros": {}}

    monkeypatch.setattr(G, "ler_rodada", ler_rodada)
    monkeypatch.setattr(T, "ProcessPoolExecutor", ThreadPoolExecutor)
    monkeypatch.setattr(T, "publicada", lambda rodada, prazo: True)
    return chamadas


def test_rodadas_respeitam_o_atraso_e_a_janela():
    r = T.rodadas_recentes(pd.Timestamp("2026-12-22 10:00"), 48)
    assert r[0] == pd.Timestamp("2026-12-20 12:00")
    assert r[-1] == pd.Timestamp("2026-12-22 06:00")          # 06z ja pode ter saido as 10h; 12z nao
    assert all(x.hour in (0, 6, 12, 18) for x in r) and r == sorted(r)


def test_montar_guarda_prazo_e_hora_valida():
    rod = pd.Timestamp("2026-12-22 06:00")
    da = T.montar(TP, rod, [1, 2, 3], campos_falsos(rod, [1, 2, 3], [TP]))
    assert da.dims == ("prazo", "latitude", "longitude")
    assert list(da.prazo.values) == [1, 2, 3]
    assert pd.Timestamp(da.valid_time.values[0]) == pd.Timestamp("2026-12-22 07:00")
    assert da.attrs["rodada"] == "2026-12-22T06:00Z"
    dp = T.montar(T_PRESS, rod, [1], campos_falsos(rod, [1], [T_PRESS]))
    assert dp.dims == ("prazo", "pressure_level", "latitude", "longitude")


def test_montar_recusa_rodada_com_prazo_faltando():
    rod = pd.Timestamp("2026-12-22 06:00")
    c = campos_falsos(rod, [1, 2], [TP])
    assert T.montar(TP, rod, [1, 2, 3], c) is None


def test_problemas_acusam_nan_e_chuva_negativa():
    rod = pd.Timestamp("2026-12-22 06:00")
    da = T.montar(TP, rod, [1], campos_falsos(rod, [1], [TP]))
    da[0, 0, 0] = np.nan
    da[0, 0, 1] = -1
    p = T.problemas(da)
    assert any("NaN" in x for x in p) and any("negativa" in x for x in p)


def test_passada_grava_um_arquivo_por_rodada_e_nao_repete(tmp_path, sem_rede):
    agora = pd.Timestamp("2026-12-22 10:00")
    reg = T.Registro(tmp_path)
    r = T.passada(tmp_path, reg, [TP], [1, 2, 3], 12, agora=agora)
    rodadas = T.rodadas_recentes(agora, 12)
    assert r == {"gravados": len(rodadas), "aguardando": 0, "falhas": 0}
    arq = T.caminho(tmp_path, TP, rodadas[-1])
    assert arq.name == "RJ_20261222_06z.nc"
    ds = xr.open_dataset(arq)
    np.testing.assert_allclose(ds.tp.values[:, 0, 0], [1e-3, 2e-3, 3e-3], rtol=1e-6)
    n = len(sem_rede)
    assert T.passada(tmp_path, reg, [TP], [1, 2, 3], 12, agora=agora)["gravados"] == 0
    assert len(sem_rede) == n                                   # nada foi baixado de novo


def test_rodada_nao_publicada_fica_para_depois(tmp_path, sem_rede, monkeypatch):
    monkeypatch.setattr(T, "publicada", lambda rodada, prazo: rodada.hour != 6)
    agora = pd.Timestamp("2026-12-22 10:00")
    r = T.passada(tmp_path, T.Registro(tmp_path), [TP], [1, 2], 12, agora=agora)
    assert r["aguardando"] == 1 and r["falhas"] == 0
    assert not T.caminho(tmp_path, TP, pd.Timestamp("2026-12-22 06:00")).exists()


def test_falha_no_download_vai_para_o_registro(tmp_path, monkeypatch):
    def quebra(*_):
        raise RuntimeError("servidor fora")
    monkeypatch.setattr(G, "ler_rodada", quebra)
    monkeypatch.setattr(T, "ProcessPoolExecutor", ThreadPoolExecutor)
    monkeypatch.setattr(T, "publicada", lambda rodada, prazo: True)
    r = T.passada(tmp_path, T.Registro(tmp_path), [TP], [1], 6, agora=pd.Timestamp("2026-12-22 10:00"))
    assert r["falhas"] == 1 and r["gravados"] == 0
    assert "servidor fora" in (tmp_path / T.DIR_TR / "_registro.jsonl").read_text()


def test_trava_impede_segunda_copia_e_limpa_trava_orfa(tmp_path):
    with T.Trava(tmp_path):
        with pytest.raises(SystemExit):
            with T.Trava(tmp_path):
                pass
    assert not (tmp_path / T.DIR_TR / "_rodando.pid").exists()
    # trava de um processo que morreu: e assumida
    (tmp_path / T.DIR_TR / "_rodando.pid").write_text(f"{T.socket.gethostname()} 999999999")
    with T.Trava(tmp_path):
        pass


def test_variavel_inexistente_no_gfs_e_recusada(tmp_path):
    with pytest.raises(SystemExit):
        T.main(["--vars", "pv", "--raiz", str(tmp_path), "--status"])
