import io
import logging
import re

import bs4
import numpy as np
import pandas as pd
import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)


class PopulationEstimates:
    BASE_URL = "https://www.ons.gov.uk"

    def __init__(self):
        self.soup = self.fetch_soup()

        self.files_to_years = {
            "Mid-2011 to mid-2014": [2011, 2012, 2013, 2014],
            "Mid-2015 to mid-2018": [2015, 2016, 2017, 2018],
            "Mid-2019 to mid-2022": [2019, 2020, 2021],
            "Mid-2025 including revised mid-2022 to mid-2024": [2022, 2023, 2024, 2025],
        }
        self.year_to_file = {
            year: file_title
            for file_title, years in self.files_to_years.items()
            for year in years
        }

        self.pop_files = {
            file_title: self.download_pop_file(file_title)
            for file_title in self.files_to_years
        }
        self.dfs = {
            year: self.process_year(year, file_title)
            for year, file_title in self.year_to_file.items()
        }

    def fetch_soup(self):
        url = "/".join(  # noqa: FLY002
            [
                self.BASE_URL,
                "peoplepopulationandcommunity",
                "populationandmigration",
                "populationestimates",
                "datasets",
                "lowersuperoutputareamidyearpopulationestimates",
            ]
        )
        resp = requests.get(url)
        resp.raise_for_status()

        return BeautifulSoup(resp.text, "html.parser")

    @property
    def data(self):
        if not self.dfs:
            raise ValueError("No data has been downloaded yet.")
        return pd.concat(self.dfs, ignore_index=True)

    @staticmethod
    def year_to_fyear(year):
        return year * 100 + (year + 1) % 100

    def download_pop_file(self, file_title: str) -> bytes:
        logger.info("Downloading file: %s", file_title)
        file_link = self.soup.find(
            "a",
            attrs={"aria-label": re.compile(re.escape(file_title))},
        )
        assert file_link is not None, f"could not find link for {file_title}"
        assert isinstance(file_link, bs4.Tag), "expected bs4.Tag"
        href = file_link["href"]

        url = f"{self.BASE_URL}/{href}"

        response = requests.get(url)
        response.raise_for_status()

        return response.content

    def process_year(self, year: int, file_title: str) -> pd.DataFrame:
        logger.info("Processing year: %s", year)
        file = io.BytesIO(self.pop_files[file_title])
        return (
            pd.read_excel(file, sheet_name=f"Mid-{year} LSOA 2021", skiprows=3)
            .rename(columns={"LSOA 2021 Code": "lsoa21cd"})
            .rename(
                columns=lambda col: (
                    m.group(1) if (m := re.match(r"^([FM]\d{1,2}).*$", col)) else col
                )
            )
            .melt(
                id_vars="lsoa21cd",
                value_vars=[f"{s}{i}" for s in "FM" for i in range(91)],
                var_name="sex_age",
                value_name="population",
            )
            .assign(
                sex=lambda x: np.where(x["sex_age"].str[0] == "M", 1, 2),
                age=lambda x: x["sex_age"].str[1:].astype("int"),
                fyear=self.year_to_fyear(year),
            )
            .drop(columns=["sex_age"])
        )
