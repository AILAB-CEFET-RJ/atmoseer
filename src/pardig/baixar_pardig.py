#!/usr/bin/env python
"""Baixa a serie do PARDIG para um recorte (padrao: o dominio do ERA5 do Rio).

PARDIG (Precipitation AI Reanalysis, Densely Inferred GPM; Google DeepMind,
arXiv:2611.13941, CC BY 4.0) e uma estimativa global de chuva a 0,1 grau, de
15 em 15 minutos. Fica num bucket publico do Google Cloud, sem login:

  LR   1999-01-01 00:00 a 2023-12-31 23:45. Usa o ERA5 como uma das entradas,
       entao NAO e independente do ERA5.
  NRT  2016-01-01 07:45 a 2025-12-31 23:45 (a versao "quase em tempo real").

Le a versao rechunked_as_timeseries: cada chunk e um bloco de 5 x 5 pontos com
a serie INTEIRA. Por isso o trabalho e dividido assim:

  etapa 1 (baixar)  cada bloco 5x5 que toca o recorte vira um arquivo em
                    pardig-bruto/<produto>/bloco_<i>_<j>.nc, com a taxa
                    original de 15 min. Rodar de novo so baixa o que falta.
  etapa 2 (juntar)  junta os blocos e grava a chuva HORARIA por mes em
                    pardig-<produto>/RJ_<ano>_<mes>.nc (mm na hora).
                    Com --grade-era5, grava tambem a media nos pixels 0,25 do
                    ERA5 em pardig-<produto>-grade-era5/.

Chuva da hora que termina em HH:00 = 1/4 h x (taxas em HH-0:45, HH-0:30,
HH-0:15 e HH:00), a convencao do artigo (Eq. A.3.8). Assim casa com o tp do
ERA5 e com o acumulado horario das estacoes.

Uso (no env `era5`, o mesmo do src/era5_gfs):
    python src/pardig/baixar_pardig.py --dry-run          # blocos e pontos do recorte
    python src/pardig/baixar_pardig.py                    # LR, as duas etapas
    python src/pardig/baixar_pardig.py --produto nrt
    python src/pardig/baixar_pardig.py --grade-era5       # tambem na grade do ERA5
    python src/pardig/baixar_pardig.py --status
"""

from __future__ import annotations

import argparse
import calendar
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

URL_BASE = "https://storage.googleapis.com/pardig_1"
PRODUTOS = {
    "lr": f"{URL_BASE}/LR/zarr_rechunked_as_timeseries/1999_to_2023/predictions.zarr",
    "nrt": f"{URL_BASE}/NRT/zarr_rechunked_as_timeseries/2016_to_2025/predictions.zarr",
}
RES = 0.1  # grau
BLOCO = 5  # pontos por bloco (chunk) em lat e em lon
PASSO = pd.Timedelta(minutes=15)

# Dominio do ERA5 em src/era5_gfs/era5_catalogo.py (centros dos pixels 0,25),
# alargado meio pixel para cada lado: assim cabem todos os pontos PARDIG de
# cada pixel do ERA5 e da para comparar na mesma escala (--grade-era5).
ERA5_NORTE, ERA5_SUL = -21.75, -23.75
ERA5_OESTE, ERA5_LESTE = -45.00, -42.50
ERA5_RES = 0.25
RECORTE_PADRAO = (
    ERA5_NORTE + ERA5_RES / 2,
    ERA5_SUL - ERA5_RES / 2,
    ERA5_OESTE - ERA5_RES / 2,
    ERA5_LESTE + ERA5_RES / 2,
)

def raiz_padrao() -> Path:
    """PARDIG_RAIZ, ou <ATMOSEER_DATA_DIR>/pardig (padrao ./data/pardig, ignorado pelo git)."""
    if os.environ.get("PARDIG_RAIZ"):
        return Path(os.environ["PARDIG_RAIZ"]).resolve()
    return (Path(os.environ.get("ATMOSEER_DATA_DIR", "./data")) / "pardig").resolve()


RAIZ_PADRAO = raiz_padrao()


def log(msg: str) -> None:
    print(msg, flush=True)


# ===================================================================== grade
@dataclass(frozen=True)
class Recorte:
    norte: float
    sul: float
    oeste: float
    leste: float

    def __post_init__(self):
        if not (-90 <= self.sul <= self.norte <= 90):
            raise ValueError("recorte: precisa de -90 <= sul <= norte <= 90")
        if not (-180 <= self.oeste <= self.leste < 180):
            raise ValueError("recorte: precisa de -180 <= oeste <= leste < 180")
        if self.oeste < 0 <= self.leste:
            raise ValueError("recorte que cruza o meridiano 0 nao e suportado")

    def indices(self) -> tuple[int, int, int, int]:
        """Indices (inclusivos) dos pontos PARDIG dentro do recorte.

        A grade vai de -90 a 90 em latitude e de 0 a 359,9 em longitude.
        """
        i0 = int(np.ceil(round((self.sul + 90) / RES, 6)))
        i1 = int(np.floor(round((self.norte + 90) / RES, 6)))
        j0 = int(np.ceil(round((self.oeste % 360) / RES, 6)))
        j1 = int(np.floor(round((self.leste % 360) / RES, 6)))
        if i0 > i1 or j0 > j1:
            raise ValueError("recorte menor que a grade de 0,1 grau: nenhum ponto")
        return i0, i1, j0, j1

    def texto(self) -> str:
        return f"N{self.norte:g} S{self.sul:g} O{self.oeste:g} L{self.leste:g}"


@dataclass(frozen=True)
class Bloco:
    bi: int  # indice do chunk em latitude
    bj: int  # indice do chunk em longitude
    lat: slice  # pontos do recorte dentro deste chunk (indices da grade)
    lon: slice

    @property
    def nome(self) -> str:
        return f"bloco_{self.bi}_{self.bj}.nc"


def blocos(rec: Recorte) -> list[Bloco]:
    """Os chunks 5x5 que tocam o recorte. Cada um e lido inteiro (o Zarr nao
    le menos que um chunk), mas so os pontos do recorte sao gravados."""
    i0, i1, j0, j1 = rec.indices()
    saida = []
    for bi in range(i0 // BLOCO, i1 // BLOCO + 1):
        for bj in range(j0 // BLOCO, j1 // BLOCO + 1):
            lat = slice(max(i0, bi * BLOCO), min(i1, bi * BLOCO + BLOCO - 1) + 1)
            lon = slice(max(j0, bj * BLOCO), min(j1, bj * BLOCO + BLOCO - 1) + 1)
            saida.append(Bloco(bi, bj, lat, lon))
    return saida


# ================================================================ caminhos
def dir_bruto(raiz: Path, produto: str) -> Path:
    return Path(raiz) / "pardig-bruto" / produto


def dir_final(raiz: Path, produto: str, grade_era5: bool = False) -> Path:
    return Path(raiz) / (f"pardig-{produto}" + ("-grade-era5" if grade_era5 else ""))


def caminho_mes(raiz: Path, produto: str, ano: int, mes: int, grade_era5=False) -> Path:
    return dir_final(raiz, produto, grade_era5) / f"RJ_{ano}_{mes}.nc"


class Registro:
    """Uma linha JSON por tentativa, em pardig-bruto/<produto>/_registro.jsonl."""

    def __init__(self, pasta: Path):
        pasta.mkdir(parents=True, exist_ok=True)
        self.caminho = pasta / "_registro.jsonl"

    def anotar(self, bloco: str, status: str, motivo: str = "", segundos=0.0):
        linha = {
            "quando": datetime.now().isoformat(timespec="seconds"),
            "bloco": bloco,
            "status": status,
            "motivo": motivo[:500],
            "segundos": round(segundos, 1),
        }
        with open(self.caminho, "a") as f:
            f.write(json.dumps(linha, ensure_ascii=False) + "\n")


# A biblioteca HDF5 por baixo do netCDF4 nao aceita duas gravacoes ao mesmo
# tempo: gravar de varias threads derruba o processo sem mensagem de erro.
# O download continua em paralelo; so a gravacao e uma de cada vez.
_GRAVACAO = threading.Lock()


def gravar_atomico(ds: xr.Dataset, destino: Path, encoding: dict) -> None:
    """Grava em .part e renomeia: interrupcao nunca deixa arquivo pela metade."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = destino.with_suffix(destino.suffix + ".part")
    with _GRAVACAO:
        ds.to_netcdf(tmp, encoding=encoding)
    tmp.replace(destino)


def conferir_recorte(pasta: Path, rec: Recorte) -> None:
    """Os blocos gravados guardam so os pontos do recorte. Mudar o recorte na
    mesma pasta misturaria recortes diferentes: melhor parar e avisar."""
    marca = pasta / "_recorte.txt"
    if marca.exists():
        antes = marca.read_text().strip()
        if antes != rec.texto():
            raise SystemExit(
                f"{pasta} foi baixada com outro recorte ({antes}). "
                "Use outro --raiz ou apague a pasta."
            )
    else:
        pasta.mkdir(parents=True, exist_ok=True)
        marca.write_text(rec.texto() + "\n")


# ================================================================ etapa 1
def validar_bloco(da: xr.DataArray) -> list[str]:
    erros = []
    t = pd.DatetimeIndex(da.time.values)
    if len(t) < 2 or not (np.diff(t.values) == PASSO.to_timedelta64()).all():
        erros.append("tempo fora do passo de 15 min")
    if bool(da.isnull().all()):
        erros.append("bloco todo vazio (NaN)")
    return erros


def baixar_bloco(url: str, b: Bloco, destino: Path) -> float:
    t0 = time.monotonic()
    pz = xr.open_zarr(url, consolidated=True, chunks=None).precipitation
    da = pz.isel(latitude=b.lat, longitude=b.lon).load()
    erros = validar_bloco(da)
    if erros:
        raise ValueError("; ".join(erros))
    da = da.assign_coords(longitude=((da.longitude + 180) % 360) - 180)
    da.attrs.update(units="m h**-1", fonte=url)
    gravar_atomico(
        da.to_dataset(),
        destino,
        {
            "precipitation": {
                "zlib": True,
                "complevel": 4,
                "chunksizes": (min(2976, da.sizes["time"]), *da.shape[1:]),
            }
        },
    )
    return time.monotonic() - t0


def etapa_baixar(raiz: Path, produto: str, rec: Recorte, paralelo: int) -> int:
    pasta = dir_bruto(raiz, produto)
    conferir_recorte(pasta, rec)
    reg = Registro(pasta)
    todos = blocos(rec)
    falta = [b for b in todos if not (pasta / b.nome).exists()]
    log(f"[{produto}] {len(todos)} blocos no recorte, {len(falta)} a baixar")
    falhas = 0
    with ThreadPoolExecutor(max_workers=paralelo) as ex:
        futuros = {
            ex.submit(baixar_bloco, PRODUTOS[produto], b, pasta / b.nome): b
            for b in falta
        }
        for n, fut in enumerate(as_completed(futuros), 1):
            b = futuros[fut]
            try:
                seg = fut.result()
                reg.anotar(b.nome, "ok", segundos=seg)
                log(f"  {n}/{len(falta)} {b.nome}: ok ({seg:.0f} s)")
            except Exception as e:  # noqa: BLE001 -- um bloco nao derruba os outros
                falhas += 1
                reg.anotar(b.nome, "falha", f"{type(e).__name__}: {e}")
                log(f"  {n}/{len(falta)} {b.nome}: FALHA {type(e).__name__}: {e}")
    if falhas:
        log(
            f"[{produto}] {falhas} bloco(s) falharam: rode de novo para tentar outra vez"
        )
    return falhas


# ================================================================ etapa 2
def chuva_horaria(taxa: xr.DataArray) -> xr.DataArray:
    """Taxa de 15 min (m/h) -> chuva da hora que termina em HH:00 (mm).

    Completa o eixo de 15 em 15 min antes (falta vira NaN), para que a janela
    de 4 passos seja sempre de uma hora. Hora com algum passo faltando = NaN.
    """
    t = pd.DatetimeIndex(taxa.time.values)
    cheio = pd.date_range(t[0], t[-1], freq=PASSO)
    if len(cheio) != len(t):
        taxa = taxa.reindex(time=cheio)
    mm = taxa.rolling(time=4, min_periods=4).sum() * 0.25 * 1000.0
    mm = mm.isel(time=pd.DatetimeIndex(mm.time.values).minute == 0)
    return mm.rename(time="valid_time")


def media_grade_era5(chuva: xr.DataArray) -> xr.DataArray:
    """Media dos pontos PARDIG dentro de cada pixel 0,25 do ERA5 (caixa de
    +/- 0,125 em volta do centro). E a comparacao justa com o ERA5."""
    lat_c = np.round(np.arange(ERA5_NORTE, ERA5_SUL - 1e-9, -ERA5_RES), 4)
    lon_c = np.round(np.arange(ERA5_OESTE, ERA5_LESTE + 1e-9, ERA5_RES), 4)

    def centro(v, centros):
        i = np.abs(np.asarray(v)[:, None] - centros[None, :]).argmin(axis=1)
        dentro = np.abs(np.asarray(v) - centros[i]) < ERA5_RES / 2
        return np.where(dentro, centros[i], np.nan)

    c = chuva.assign_coords(
        lat_era5=("latitude", centro(chuva.latitude.values, lat_c)),
        lon_era5=("longitude", centro(chuva.longitude.values, lon_c)),
    )
    m = c.groupby("lat_era5").mean("latitude").groupby("lon_era5").mean("longitude")
    m = m.rename(lat_era5="latitude", lon_era5="longitude")
    return m.sortby("latitude", ascending=False).sortby("longitude")


def horas_do_mes(ano: int, mes: int) -> pd.DatetimeIndex:
    """As mesmas horas dos arquivos do ERA5 (src/era5_gfs): 00:00 do dia 1 a
    23:00 do ultimo dia."""
    dias = calendar.monthrange(ano, mes)[1]
    return pd.date_range(f"{ano}-{mes:02d}-01", periods=dias * 24, freq="h")


def meses_do_periodo(
    t: pd.DatetimeIndex, anos=None, meses=None
) -> list[tuple[int, int]]:
    """Meses que a serie horaria toca. Hora sem dado (comeco e fim da serie)
    fica NaN no arquivo do mes."""
    return [
        (p.year, p.month)
        for p in pd.period_range(t[0], t[-1], freq="M")
        if (not anos or p.year in anos) and (not meses or p.month in meses)
    ]


def etapa_juntar(
    raiz: Path, produto: str, rec: Recorte, anos, meses, grade_era5: bool
) -> int:
    pasta = dir_bruto(raiz, produto)
    todos = blocos(rec)
    faltam = [b.nome for b in todos if not (pasta / b.nome).exists()]
    if faltam:
        log(
            f"[{produto}] faltam {len(faltam)} blocos (ex.: {faltam[0]}): rode a etapa 1"
        )
        return 1
    log(f"[{produto}] juntando {len(todos)} blocos (chuva horaria em mm)")
    partes = []
    for b in todos:
        with xr.open_dataset(pasta / b.nome) as ds:
            partes.append(chuva_horaria(ds.precipitation.load()))
    chuva = xr.combine_by_coords([p.to_dataset(name="precipitacao") for p in partes])
    chuva = chuva.precipitacao.sortby("latitude", ascending=False).sortby("longitude")
    chuva = chuva.astype("float32")
    chuva.attrs.update(
        units="mm",
        long_name="Chuva acumulada na hora que termina em valid_time",
        fonte=f"PARDIG {produto.upper()} (Google DeepMind, arXiv:2611.13941, CC BY 4.0)",
        metodo="1/4 h x soma das taxas em HH-0:45, HH-0:30, HH-0:15 e HH:00",
    )
    t = pd.DatetimeIndex(chuva.valid_time.values)
    lista = meses_do_periodo(t, anos, meses)
    saidas = [(False, chuva)]
    if grade_era5:
        g = media_grade_era5(chuva).astype("float32")
        g.attrs.update(
            chuva.attrs,
            metodo=chuva.attrs["metodo"] + "; media dos pontos no pixel 0,25 do ERA5",
        )
        saidas.append((True, g))
    gravados = 0
    for em_era5, serie in saidas:
        for ano, mes in lista:
            destino = caminho_mes(raiz, produto, ano, mes, em_era5)
            if destino.exists():
                continue
            parte = serie.reindex(valid_time=horas_do_mes(ano, mes))
            gravar_atomico(
                parte.to_dataset(name="precipitacao"),
                destino,
                {"precipitacao": {"zlib": True, "complevel": 4}},
            )
            gravados += 1
    log(
        f"[{produto}] {gravados} arquivo(s) mensais gravados em {dir_final(raiz, produto)}"
        + (f" e {dir_final(raiz, produto, True)}" if grade_era5 else "")
    )
    return 0


# ================================================================== status
def status(raiz: Path, produto: str, rec: Recorte) -> None:
    pasta = dir_bruto(raiz, produto)
    todos = blocos(rec)
    ok = [b for b in todos if (pasta / b.nome).exists()]
    log(f"[{produto}] blocos: {len(ok)}/{len(todos)} baixados em {pasta}")
    reg = pasta / "_registro.jsonl"
    if reg.exists():
        ultimas = {}
        for linha in reg.read_text().splitlines():
            d = json.loads(linha)
            ultimas[d["bloco"]] = d
        for b in todos:
            d = ultimas.get(b.nome)
            if d and d["status"] != "ok" and not (pasta / b.nome).exists():
                log(f"  {b.nome}: {d['status']} -- {d['motivo']}")
    for em_era5 in (False, True):
        d = dir_final(raiz, produto, em_era5)
        if d.exists():
            log(f"  {d.name}: {len(list(d.glob('RJ_*.nc')))} meses")


# ==================================================================== main
def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--produto", choices=sorted(PRODUTOS), default="lr")
    p.add_argument("--etapa", choices=("baixar", "juntar", "todas"), default="todas")
    p.add_argument(
        "--recorte",
        nargs=4,
        type=float,
        metavar=("NORTE", "SUL", "OESTE", "LESTE"),
        help="padrao: dominio do ERA5 do Rio, alargado meio pixel",
    )
    p.add_argument("--anos", nargs="+", type=int, help="so estes anos na etapa 2")
    p.add_argument("--meses", nargs="+", type=int, help="so estes meses na etapa 2")
    p.add_argument(
        "--grade-era5",
        action="store_true",
        help="grava tambem a media nos pixels 0,25 do ERA5",
    )
    p.add_argument("--paralelo", type=int, default=4, help="downloads simultaneos")
    p.add_argument(
        "--raiz",
        type=Path,
        default=RAIZ_PADRAO,
        help="onde gravar (padrao: PARDIG_RAIZ, ou $ATMOSEER_DATA_DIR/pardig, ou ./data/pardig)",
    )
    p.add_argument(
        "--dry-run", action="store_true", help="so mostra o que seria baixado"
    )
    p.add_argument("--status", action="store_true")
    a = p.parse_args(argv)

    rec = Recorte(*(a.recorte or RECORTE_PADRAO))
    if a.grade_era5 and a.recorte:
        p.error("--grade-era5 so vale para o recorte padrao (dominio do ERA5)")

    if a.dry_run:
        i0, i1, j0, j1 = rec.indices()
        bs = blocos(rec)
        log(f"[{a.produto}] {PRODUTOS[a.produto]}")
        log(
            f"recorte {rec.texto()}: {i1 - i0 + 1} x {j1 - j0 + 1} pontos de 0,1 grau, "
            f"{len(bs)} blocos 5x5"
        )
        return 0
    if a.status:
        status(a.raiz, a.produto, rec)
        return 0

    falhas = 0
    if a.etapa in ("baixar", "todas"):
        falhas = etapa_baixar(a.raiz, a.produto, rec, a.paralelo)
    if a.etapa in ("juntar", "todas") and not falhas:
        falhas = etapa_juntar(a.raiz, a.produto, rec, a.anos, a.meses, a.grade_era5)
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
