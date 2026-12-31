
import csv
import io
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlencode


PROJECT_ROOT = Path(__file__).resolve().parent.parent

OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_FILE = OUTPUT_DIR / "ecb_exchange_rates.csv"

BASE_URL = "https://data-api.ecb.europa.eu/service/data"

# ECB daily exchange rates against the euro.
# EUR is the base currency, so it is not requested as a separate series.
SERIES_KEY = "D.USD+GBP+CHF+INR.EUR.SP00.A"

PARAMETERS = {
    "format": "csvdata",
    "lastNObservations": 10,
}

MAX_RETRIES = 3


def fetch_exchange_rates():
    url = (
        f"{BASE_URL}/EXR/{SERIES_KEY}?"
        f"{urlencode(PARAMETERS)}"
    )

    request = Request(
        url,
        headers={
            "User-Agent": "NeoLedger/1.0",
            "Accept": "text/csv",
        },
    )

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(
                f"Requesting ECB exchange rates "
                f"(attempt {attempt}/{MAX_RETRIES})..."
            )

            with urlopen(request, timeout=30) as response:
                response_text = response.read().decode("utf-8")

            reader = csv.DictReader(io.StringIO(response_text))

            if not reader.fieldnames:
                raise ValueError("ECB returned an empty CSV response.")

            required_columns = {
                "CURRENCY",
                "TIME_PERIOD",
                "OBS_VALUE",
            }

            missing_columns = required_columns - set(reader.fieldnames)

            if missing_columns:
                raise ValueError(
                    f"ECB response is missing columns: "
                    f"{sorted(missing_columns)}"
                )

            rows = list(reader)

            if not rows:
                raise ValueError("ECB returned no exchange-rate records.")

            print(f"Successfully fetched {len(rows)} exchange-rate records.")

            return reader.fieldnames, rows

        except (HTTPError, URLError, TimeoutError, OSError) as error:
            print(f"Request failed: {error}")

            if attempt == MAX_RETRIES:
                raise RuntimeError(
                    "Could not retrieve exchange rates from the ECB "
                    "after three attempts."
                ) from error

            wait_seconds = 2 ** attempt
            print(f"Retrying in {wait_seconds} seconds...")
            time.sleep(wait_seconds)


def save_exchange_rates(fieldnames, rows):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    with OUTPUT_FILE.open(
        mode="w",
        newline="",
        encoding="utf-8",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Exchange rates saved to: {OUTPUT_FILE}")


def main():
    print("Starting NeoLedger ECB ingestion...")

    fieldnames, rows = fetch_exchange_rates()

    save_exchange_rates(fieldnames, rows)

    print("\nECB INGESTION SUMMARY")
    print("=" * 35)
    print(f"Records fetched: {len(rows)}")
    print(f"Currencies: {sorted({row['CURRENCY'] for row in rows})}")
    print(f"Output file: {OUTPUT_FILE}")

    print("\nSample exchange-rate records:")

    for row in rows[:5]:
        print(
            f"{row['TIME_PERIOD']} | "
            f"{row['CURRENCY']} | "
            f"{row['OBS_VALUE']}"
        )

    print("\nECB ingestion completed successfully!")


if __name__ == "__main__":
    main()
