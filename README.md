# Mechanistic Air Emissions Simulator (MAES)

MAES simulates air emissions from oil and gas sites described in Excel study sheets.

## Requirements

- Python 3.12, 3.13 or 3.14
- Git

No administrator rights, conda or IDE are needed.

## Install and run

```
git clone https://github.com/CSU-METEC/MAES
cd MAES
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python src/SiteMain2.py -s C3/C3_Prototypical_Sites/P2_2stages_flare.xlsx -mc 2
```

On macOS or Linux, activate the environment with `source .venv/bin/activate` instead.

The run takes a few seconds and writes its results under `output/`. Run every command from the
`MAES` folder.

Useful options (`python src/SiteMain2.py --help` lists them all):

| Option | Meaning |
|---|---|
| `-s` | Study sheet, relative to `input/Studies/`. Without it, `MEET2/ConstantSeparator.xlsx` runs |
| `-mc` | Number of Monte Carlo iterations |
| `-w` | Number of parallel workers |
| `-or` | Folder to write results to, instead of `output/` |

## Running your own studies

Put your study sheet in a folder under `input/Studies/`, for example
`input/Studies/MyStudies/MySite.xlsx`, and run:

```
python src/SiteMain2.py -s MyStudies/MySite.xlsx
```

Paths inside a study sheet, such as its gas-composition file or factors file, are read from the
`MAES` folder, so write them as `input/...`. The sheets in `input/Studies/TestBatch/` are
worked examples: well pads with one, two and three stages of separation, and a compressor
station with a dehydrator. Running from another folder is not supported yet (issue #18).

## Supported Python versions

Python 3.12 to 3.14. Python 3.15 is not supported yet: MAES needs pandas below version 3, which
does not install on 3.15 (issue #148). Every pull request is tested on Windows, macOS and Linux with the
oldest and newest supported versions. The minimum rises each October, when the oldest supported Python
version reaches end of life.

## Other ways to install

- **conda:** create and activate an environment with Python 3.12 to 3.14, then run the same
  `pip install -r requirements.txt`.
- **Poetry:** `poetry install`, then `poetry run python src/SiteMain2.py ...`.
- **Docker:** `docker build -t maes .`, then
  `docker run --rm -v "$PWD/output:/maes/output" maes -s C3/C3_Prototypical_Sites/P2_2stages_flare.xlsx`.
  Arguments after the image name go to `SiteMain2.py`; results appear in `output/`. In Windows
  Command Prompt, write `%cd%` instead of `$PWD`.

## Tests

```
pytest test
pytest test -m studies
```

The second command runs every study sheet in `input/Studies/` (about a minute).
