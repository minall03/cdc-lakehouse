"""Download the real nycflights13 flights table (336,776 rows, public, via the Rdatasets mirror on GitHub)."""
import pathlib, urllib.request
URL = "https://raw.githubusercontent.com/vincentarelbundock/Rdatasets/master/csv/nycflights13/flights.csv"
p = pathlib.Path("data/flights_source.csv"); p.parent.mkdir(exist_ok=True)
if not p.exists(): urllib.request.urlretrieve(URL, p)
print(p, p.stat().st_size // 1_000_000, "MB")
