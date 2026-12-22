#!/usr/bin/env python
"""Baixa o GFS 0,25 grau em TEMPO REAL: cada rodada nova, assim que sai.

Complementa o baixar_gfs.py, que monta a serie historica mes a mes. Aqui o
objetivo e guardar a previsao como ela estava disponivel na hora, para comparar
depois com a previsao do nosso modelo:

  * um arquivo por rodada (00/06/12/18 UTC) e por variavel, com os prazos de
    1 a --prazos horas (padrao 24): gfs-tempo-real/<conjunto>/<var>/RJ_<AAAAMMDD>_<HH>z.nc
  * mesma grade 9 x 11, nomes curtos e unidades do ERA5 (as do baixar_gfs.py);
    acumulados e medias ja convertidos para valor horario.

Uma rodada so e baixada quando o ultimo prazo pedido ja foi publicado (o GFS
leva umas 3,5 a 5 h para sair). Rodadas que ja tem arquivo sao puladas, entao
rodar de novo nao repete nada; as das ultimas --horas-atras (padrao 48 h) que
faltarem sao buscadas, o que cobre uma parada do processo.

Uso:
    python src/era5_gfs/baixar_gfs_tempo_real.py                 # uma passada e sai
    python src/era5_gfs/baixar_gfs_tempo_real.py --continuo      # laco: uma passada a cada 15 min
    python src/era5_gfs/baixar_gfs_tempo_real.py --status
    python src/era5_gfs/baixar_gfs_tempo_real.py --vars tp cp cape --prazos 12

Para deixar rodando (ex.: no no de entrada do Santos Dumont):
    nohup python -u src/era5_gfs/baixar_gfs_tempo_real.py --continuo > gfs_tempo_real.log 2>&1 &
So uma copia roda por pasta: uma segunda sai avisando (arquivo _rodando.pid).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

import baixar_gfs as G
import era5_catalogo as C
import era5_comum as M

DIR_TR = "gfs-tempo-real"
ATRASO_MINIMO = pd.Timedelta(hours=3)        # antes disso a rodada certamente ainda nao saiu


# ================================================================== rodadas
def rodadas_recentes(agora: pd.Timestamp, horas_atras: int) -> list[pd.Timestamp]:
    """Rodadas 00/06/12/18 UTC entre agora - horas_atras e agora - ATRASO_MINIMO, da mais antiga a mais nova."""
    fim = (agora - ATRASO_MINIMO).floor("6h")
    inicio = (agora - pd.Timedelta(hours=horas_atras)).ceil("6h")
    return list(pd.date_range(inicio, fim, freq="6h"))


def caminho(raiz: Path, v: G.VarGFS, rodada: pd.Timestamp) -> Path:
    return Path(raiz) / DIR_TR / v.conjunto / v.curto / f"RJ_{rodada:%Y%m%d_%H}z.nc"


def pendentes(raiz: Path, vars_: list[G.VarGFS], rodadas) -> list[tuple[pd.Timestamp, list[G.VarGFS]]]:
    saida = []
    for r in rodadas:
        faltam = [v for v in vars_ if not caminho(raiz, v, r).exists()]
        if faltam:
            saida.append((r, faltam))
    return saida


def publicada(rodada: pd.Timestamp, prazo: int) -> bool:
    """O ultimo prazo da rodada ja tem .idx publicado?"""
    from herbie import Herbie
    h = Herbie(rodada, model="gfs", product="pgrb2.0p25", fxx=prazo, priority=G.FONTES, verbose=False)
    return h.idx is not None and h.grib is not None


# =================================================================== montar
def montar(v: G.VarGFS, rodada: pd.Timestamp, prazos: list[int], campos: dict) -> xr.DataArray | None:
    """Campos de G.ler_rodada -> DataArray (prazo, [nivel,] lat, lon); None se faltar algum prazo."""
    horas = [rodada + pd.Timedelta(hours=p) for p in prazos]
    chaves = [(v.curto, v.conjunto, h.isoformat()) for h in horas]
    if any(k not in campos for k in chaves):
        return None
    lat, lon = M.grade_esperada()
    dados = np.stack([campos[k] for k in chaves]).astype("float32")
    dims = ["prazo", "latitude", "longitude"]
    coords = dict(prazo=np.array(prazos, dtype="int16"), latitude=lat, longitude=lon)
    if v.conjunto == "pressure":
        dims.insert(1, "pressure_level")
        coords["pressure_level"] = C.NIVEIS
    da = xr.DataArray(dados, name=v.curto, dims=dims, coords=coords)
    da = da.assign_coords(valid_time=("prazo", pd.DatetimeIndex(horas).values))
    da.attrs.update(rodada=f"{rodada:%Y-%m-%dT%H:%M}Z", fonte="NOAA GFS 0.25 (pgrb2.0p25)",
                    prazo_unidade="horas apos a rodada",
                    nota="mesmos nomes e unidades do ERA5; acumulados e medias por hora")
    return da


def problemas(da: xr.DataArray) -> list[str]:
    p = []
    if da.sizes["latitude"] != len(M.grade_esperada()[0]) or da.sizes["longitude"] != len(M.grade_esperada()[1]):
        p.append(f"grade {da.sizes['latitude']}x{da.sizes['longitude']} inesperada")
    n = int(np.isnan(da.values).sum())
    if n:
        p.append(f"{n} valores NaN")
    if da.name in ("tp", "cp") and float(np.nanmin(da.values)) < 0:
        p.append("chuva negativa")
    return p


# ================================================================ registro
class Registro:
    def __init__(self, raiz: Path):
        self.caminho = Path(raiz) / DIR_TR / "_registro.jsonl"
        self.caminho.parent.mkdir(parents=True, exist_ok=True)

    def anotar(self, rodada, var: str, status: str, motivo: str = "") -> None:
        linha = {"quando": datetime.now().isoformat(timespec="seconds"), "rodada": f"{rodada:%Y-%m-%dT%H}",
                 "var": var, "status": status, "motivo": motivo[:500]}
        with open(self.caminho, "a") as f:
            f.write(json.dumps(linha, ensure_ascii=False) + "\n")


class Trava:
    """Impede duas copias na mesma pasta. Sobrevive a um processo morto (pid que nao existe mais)."""

    def __init__(self, raiz: Path):
        self.arq = Path(raiz) / DIR_TR / "_rodando.pid"
        self.arq.parent.mkdir(parents=True, exist_ok=True)
        self.minha = f"{socket.gethostname()} {os.getpid()}"

    def _viva(self, conteudo: str) -> bool:
        try:
            host, pid = conteudo.split()
            if host != socket.gethostname():
                return True                    # outro no: nao da para saber, entao respeita
            os.kill(int(pid), 0)
            return True
        except (ValueError, ProcessLookupError):
            return False
        except PermissionError:
            return True

    def __enter__(self):
        for _ in range(2):
            try:
                fd = os.open(self.arq, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.write(fd, self.minha.encode())
                os.close(fd)
                return self
            except FileExistsError:
                dono = self.arq.read_text().strip()
                if self._viva(dono):
                    raise SystemExit(f"ja ha uma copia rodando ({dono}); se nao houver, apague {self.arq}")
                self.arq.unlink(missing_ok=True)
        raise SystemExit(f"nao consegui criar {self.arq}")

    def __exit__(self, *_):
        if self.arq.exists() and self.arq.read_text().strip() == self.minha:
            self.arq.unlink()


# ================================================================== passada
def baixar_rodada(raiz: Path, reg: Registro, rodada: pd.Timestamp, vars_: list[G.VarGFS], prazos: list[int]) -> int:
    """Baixa uma rodada; devolve quantos arquivos gravou."""
    chaves = [f"{v.conjunto}|{v.curto}" for v in vars_]
    tmp = tempfile.mkdtemp(prefix="gfs_tr_", dir=str(Path(raiz) / DIR_TR))
    try:
        # processo separado: o eccodes nao e thread-safe e assim a memoria volta a cada rodada
        with ProcessPoolExecutor(max_workers=1) as pool:
            res = pool.submit(G.ler_rodada, rodada.isoformat(), prazos, chaves, tmp).result()
    except Exception as exc:                                              # noqa: BLE001
        res = {"campos": {}, "erros": {"*": f"{type(exc).__name__}: {exc}"[:300]}}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    gravados = 0
    for v in vars_:
        rot = f"{rodada:%Y-%m-%d %H}z {v.conjunto:<8} {v.curto:<6}"
        da = montar(v, rodada, prazos, res["campos"])
        motivo = res["erros"].get(f"{v.conjunto}|{v.curto}") or res["erros"].get("*", "")
        if da is None:
            reg.anotar(rodada, v.curto, "falha", motivo or "prazo faltando")
            print(f"  FALHA {rot} {motivo[:150]}", flush=True)
            continue
        p = problemas(da)
        if p:
            reg.anotar(rodada, v.curto, "falha", "; ".join(p))
            print(f"  FALHA {rot} {'; '.join(p)}", flush=True)
            continue
        M.gravar_atomico(da, caminho(raiz, v, rodada))
        reg.anotar(rodada, v.curto, "ok")
        gravados += 1
        print(f"  ok    {rot}", flush=True)
    return gravados


def passada(raiz: Path, reg: Registro, vars_, prazos: list[int], horas_atras: int, agora=None) -> dict:
    agora = agora if agora is not None else pd.Timestamp.now(tz="UTC").tz_localize(None)
    resumo = {"gravados": 0, "aguardando": 0, "falhas": 0}
    for rodada, faltam in pendentes(raiz, vars_, rodadas_recentes(agora, horas_atras)):
        try:
            if not publicada(rodada, max(prazos)):
                resumo["aguardando"] += 1
                continue
        except Exception as exc:                                          # noqa: BLE001
            print(f"  aviso {rodada:%Y-%m-%d %H}z: nao consegui consultar ({type(exc).__name__}: {exc})"[:200], flush=True)
            resumo["aguardando"] += 1
            continue
        n = baixar_rodada(raiz, reg, rodada, faltam, prazos)
        resumo["gravados"] += n
        resumo["falhas"] += len(faltam) - n
    return resumo


def status(raiz: Path, vars_, horas_atras: int) -> None:
    agora = pd.Timestamp.now(tz="UTC").tz_localize(None)
    rod = rodadas_recentes(agora, horas_atras)
    for v in vars_:
        pasta = Path(raiz) / DIR_TR / v.conjunto / v.curto
        todos = sorted(pasta.glob("RJ_*z.nc")) if pasta.exists() else []
        janela = sum(caminho(raiz, v, r).exists() for r in rod)
        ultimo = todos[-1].stem[3:] if todos else "-"
        print(f"  {v.conjunto:<8} {v.curto:<7} {len(todos):>5} rodadas no total | "
              f"{janela}/{len(rod)} nas ultimas {horas_atras} h | ultima {ultimo}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--vars", nargs="+", default=["tp"], metavar="CURTO",
                    help="nomes curtos do catalogo (padrao: tp); 'todas' = todas as disponiveis")
    ap.add_argument("--prazos", type=int, default=24, help="guarda os prazos 1..N h de cada rodada (padrao 24)")
    ap.add_argument("--horas-atras", type=int, default=48, help="busca rodadas faltando ate N h atras (padrao 48)")
    ap.add_argument("--continuo", action="store_true", help="repete a passada para sempre")
    ap.add_argument("--intervalo", type=int, default=15, help="minutos entre passadas no modo continuo")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--raiz", type=Path, default=M.RAIZ_PADRAO)
    a = ap.parse_args(argv)

    validas = [v for v in G.CATALOGO if v.tipo not in ("ausente", "estatica")]
    if a.vars == ["todas"]:
        vars_ = validas
    else:
        vars_ = [v for v in validas if v.curto in a.vars]
        desconhecidas = set(a.vars) - {v.curto for v in vars_}
        if desconhecidas:
            ap.error(f"variaveis sem equivalente no GFS: {sorted(desconhecidas)} (veja baixar_gfs.py --listar)")
    if not 1 <= a.prazos <= 120:
        ap.error("--prazos deve ficar entre 1 e 120 (o GFS e horario so ate 120 h)")
    prazos = list(range(1, a.prazos + 1))

    if a.status:
        status(a.raiz, vars_, a.horas_atras)
        return 0

    reg = Registro(a.raiz)
    with Trava(a.raiz):
        while True:
            t0 = time.time()
            print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] passada: {len(vars_)} variavel(is), prazos 1-{a.prazos} h",
                  flush=True)
            r = passada(a.raiz, reg, vars_, prazos, a.horas_atras)
            print(f"  -> {r['gravados']} gravado(s), {r['aguardando']} rodada(s) ainda nao publicada(s), "
                  f"{r['falhas']} falha(s) [{time.time() - t0:.0f} s]", flush=True)
            if not a.continuo:
                return 1 if r["falhas"] else 0
            time.sleep(max(60, a.intervalo * 60 - (time.time() - t0)))


if __name__ == "__main__":
    sys.exit(main())
