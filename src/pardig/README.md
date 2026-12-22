# Download do PARDIG

Baixa a série do **PARDIG** (*Precipitation AI Reanalysis, Densely Inferred GPM*, Google
DeepMind, [arXiv:2611.13941](https://arxiv.org/abs/2611.13941), licença CC BY 4.0): chuva
global a 0,1° (~10 km), de 15 em 15 minutos, aprendida a partir das observações de satélite
do GPM. Fica num bucket público do Google Cloud (`gs://pardig_1`), **sem login**.

O recorte padrão é o domínio do ERA5 do Rio (`src/era5_gfs`), alargado meio pixel para cada
lado: 22 × 28 pontos, lat −23,8..−21,7, lon −45,1..−42,4. Assim cada pixel 0,25° do ERA5
tem todos os seus pontos PARDIG, e dá para comparar os dois na mesma escala.

## Produtos

| produto | período | observação |
|---|---|---|
| `lr` (padrão) | 1999-01-01 a 2023-12-31 | Usa o **próprio ERA5** como uma das entradas, junto com os satélites. Não é independente do ERA5. |
| `nrt` | 2016-01-01 07:45 a 2025-12-31 | Versão "quase em tempo real". |

A variável original é **taxa instantânea** (m/h). O script converte para **chuva na hora**
(mm): a hora que termina em `HH:00` soma ¼ h × as taxas em HH−0:45, HH−0:30, HH−0:15 e
HH:00 (Eq. A.3.8 do artigo). É a mesma convenção do `tp` do ERA5 e do acumulado horário
das estações.

## Instalação

Usa o mesmo ambiente do `src/era5_gfs` (Zarr 3, Python ≥ 3.11):

```bash
conda create -n era5 python=3.12 -y
conda activate era5
pip install -r src/era5_gfs/requirements-era5.txt
```

## Uso

```bash
python src/pardig/baixar_pardig.py --dry-run                 # pontos e blocos do recorte
python src/pardig/baixar_pardig.py                           # LR, 1999-2023 (~1 min)
python src/pardig/baixar_pardig.py --produto nrt
python src/pardig/baixar_pardig.py --grade-era5              # também na grade 0,25° do ERA5
python src/pardig/baixar_pardig.py --status

# outro recorte (norte sul oeste leste), por exemplo um ponto
python src/pardig/baixar_pardig.py --recorte -22.9 -22.9 -43.2 -43.2 --raiz dados-ponto
```

Os dados vão para `$ATMOSEER_DATA_DIR/pardig` (sem a variável, `./data/pardig`, que o git
ignora), seguindo a convenção de pastas do repositório. Para mudar, use `--raiz <dir>` ou
`PARDIG_RAIZ=<dir>`.

| etapa | saída | conteúdo |
|---|---|---|
| 1 `baixar` | `pardig-bruto/<produto>/bloco_<i>_<j>.nc` | taxa original de 15 min, um arquivo por bloco 5×5 do Zarr |
| 2 `juntar` | `pardig-<produto>/RJ_<ano>_<mes>.nc` | chuva horária em mm, variável `precipitacao`, coordenadas `valid_time`, `latitude`, `longitude` |
| 2 com `--grade-era5` | `pardig-<produto>-grade-era5/RJ_<ano>_<mes>.nc` | média dos pontos dentro de cada pixel do ERA5 (9 × 11) |

* `--etapa baixar` ou `--etapa juntar` roda só uma etapa; `--anos` e `--meses` limitam a
  etapa 2.
* As horas de cada arquivo mensal são as mesmas dos arquivos do ERA5: de 00:00 do dia 1 a
  23:00 do último dia. Hora sem dado fica `NaN` (por exemplo a 00:00 de 01/01/1999, que
  precisaria das taxas de 1998, e o começo do NRT).
* **Se o processo parar**, rode o mesmo comando de novo: o que já está gravado é pulado, e
  os arquivos são gravados de forma atômica (`.part` → rename). Cada tentativa fica em
  `pardig-bruto/<produto>/_registro.jsonl`.
* A pasta guarda o recorte usado (`_recorte.txt`). Mudar o recorte na mesma pasta é
  barrado, para não misturar recortes; use outro `--raiz`.

**Tamanho:** cada bloco 5×5 traz a série inteira (o Zarr não lê menos que isso) e leva ~2 s.
O recorte padrão do LR são 35 blocos: ~390 MB em `pardig-bruto/`, ~60 MB na chuva horária e
~20 MB na grade do ERA5. A etapa 2 carrega a série horária toda na memória (~1 GB no LR).

## Testes

Não usam rede:

```bash
python -m pytest src/pardig/tests -q
```
