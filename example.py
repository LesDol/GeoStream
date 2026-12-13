"""Run with Python 3 while GeoStream is listening on localhost."""
import json
from urllib.request import Request, urlopen

base = "http://127.0.0.1:8787/v1/"
with urlopen(base + "points") as response:
    cursor = json.load(response)["seq"]
payload = {"id":"car-1", "kind":"car", "lat":55.03, "lon":82.92}
request = Request(base + "points", json.dumps(payload).encode(),
                  {"Content-Type": "application/json"})
with urlopen(request) as response:
    sequence = json.load(response)[0]["seq"]
with urlopen(base + f"stream?id=car-1&after={cursor}", timeout=5) as response:
    for line in response:
        if line.startswith(b"data: "):
            point = json.loads(line[6:])
            if point["seq"] == sequence:
                print(point)
                break
