"""Enregistre (ou met à jour) le connecteur Debezium."""
import json
import os
import time
import urllib.request

URL = os.getenv("CONNECT_URL", "http://connect:8083")


def main():
    with open(os.path.join(os.path.dirname(__file__), "..", "connect", "debezium-connector.json")) as f:
        spec = json.load(f)
    request = urllib.request.Request(f"{URL}/connectors/{spec['name']}/config", method="PUT",
                                     data=json.dumps(spec["config"]).encode(),
                                     headers={"Content-Type": "application/json"})
    for attempt in range(60):
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                print("connecteur enregistré", response.status)
                return
        except Exception as exc:
            print("Kafka Connect pas prêt :", exc)
            time.sleep(5)
    raise SystemExit("échec de l'enregistrement")


if __name__ == "__main__":
    main()
