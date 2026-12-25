# **gp-cfb-raw** <a href='https://py.sportsdataverse.org'><img alt="sportsdataverse-py logo" src='https://raw.githubusercontent.com/sportsdataverse/sportsdataverse-py/main/docs/static/img/sdv-py-logo.png' align="right" width="20%" min-width="100px"/></a>

**College football games processed for Game on Paper, 2006 to 2022, with team summaries.**

<!-- badges: start -->

[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/gp-cfb-raw/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/gp-cfb-raw?style=for-the-badge)](https://github.com/sportsdataverse/gp-cfb-raw/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/gp-cfb-raw?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/gp-cfb-raw)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

This repository holds ESPN college football games, processed with
[sportsdataverse-py](https://github.com/sportsdataverse/sportsdataverse-py) for
[Game on Paper](https://gameonpaper.com), and season summaries for each FBS team. It is an archive: its games stop with
the 2022 season, and nothing updates it on a schedule.

For current games use [cfbfastR-cfb-raw](https://github.com/sportsdataverse/cfbfastR-cfb-raw).

## **Pipeline diagram**

```mermaid
flowchart LR
    E[ESPN] --> S[scrape_cfb_schedules.py]
    S --> C[cfb/schedules/]
    C --> J[scrape_cfb_json.py]
    E --> J
    J --> F[cfb/json/final/]
    R[cfbfastR play-by-play] --> T[R/team_agg.R]
    T --> U[cfb/team_summaries/]
```

## **What it produces**

| Dataset | Path | Seasons |
|---|---|---|
| Processed games | `cfb/json/final/{game_id}.json` | 2006-2022 |
| Season schedules | `cfb/schedules/{rds,parquet,csv}/` | 2002-2023 |
| All schedules in one file | `cfb/cfb_schedule_master.parquet` | 2002-2023 |
| Team summaries | `cfb/team_summaries/{year}/{team}/{overall,passing,receiving,rushing}.csv` | 2014-2022 |

- Game ids are ESPN's. A team's folder is its ESPN abbreviation, such as `AFA`.
- A game file has the plays, drives, box scores, win probability, the big plays and the game excitement index (`gei`).
- Almost every scheduled game from 2006 to 2022 has a file. In 2020, 565 of 627 do, because many games were canceled.
- `overall.csv` has one row for the team. The other three have one row per player.

## **Usage**

### **Read a game and a team summary**

```python
import pandas as pd
import requests

base = "https://raw.githubusercontent.com/sportsdataverse/gp-cfb-raw/main/cfb"
game = requests.get(f"{base}/json/final/401507088.json", timeout=60).json()
len(game["plays"])
# 174

passing = pd.read_csv(f"{base}/team_summaries/2022/AFA/passing.csv")
passing.loc[0, ["passer_player_name", "plays", "yards"]].tolist()
# ['Haaziq Daniels', 89, 750]
```

### **Run the collection**

```sh
python python/scrape_cfb_schedules.py -s 2022 -e 2022
python python/scrape_cfb_json.py -s 2022 -e 2022
Rscript R/team_agg.R
```

The first two read live ESPN pages and fetch every game again. `team_agg.R` needs the cfbfastR package, starts at 2014
and rewrites every season.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
gp-cfb-raw/
├── R/   # R pipeline stages and publish toolchain
│   └── team_agg.R
├── cfb/
│   ├── json/
│   ├── schedules/
│   └── team_summaries/
├── python/   # Python pipeline stages, numbered in build order
│   ├── scrape_cfb_json.py
│   ├── scrape_cfb_pbp.py
│   └── scrape_cfb_schedules.py
└── scripts/   # bash drivers (the daily/weekly entry points)
    └── daily_cfb_scraper.sh
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

There are no reports for this repository.

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

There are no workflows. The files change only when someone runs the scripts.

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| _none_ | — | — |

<!-- END GENERATED: status -->

## **Consumers**

These files were made for [Game on Paper](https://gameonpaper.com). No SportsDataverse package loads them.

Related repositories: [cfbfastR-raw](https://github.com/sportsdataverse/cfbfastR-raw), another older store of the same
games, and [cfbfastR-cfb-raw](https://github.com/sportsdataverse/cfbfastR-cfb-raw), the current one.

## **Stage inventory**

| Script | What it does |
|---|---|
| `python/scrape_cfb_schedules.py` | Collects a season's schedule |
| `python/scrape_cfb_json.py` | Collects and processes each game |
| `python/scrape_cfb_pbp.py` | An older collector, not used by the script below |
| `R/team_agg.R` | Builds the team summaries |
| `scripts/daily_cfb_scraper.sh` | Runs the first two, then commits and pushes |

## **Maintainer setup**

```sh
pip install -r requirements.txt
bash scripts/daily_cfb_scraper.sh -s 2022 -e 2022
```

The second line pulls, collects, commits and **pushes the branch you are on**. Run it from `main`. It also sets this clone's
git user to "Github Action".

## **The SportsDataverse**

`gp-cfb-raw` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It holds the older game files made for [Game on Paper](https://gameonpaper.com).

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/gp-cfb-raw.svg?color=eee&logo=github&style=for-the-badge&label=Star%20gp--cfb--raw&maxAge=2592000)](https://github.com/sportsdataverse/gp-cfb-raw)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{gp_cfb_raw,
  author = {Gilani, Saiem},
  title = {gp-cfb-raw: processed college football games for the SportsDataverse},
  url = {https://github.com/sportsdataverse/gp-cfb-raw},
  year = {2026}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
