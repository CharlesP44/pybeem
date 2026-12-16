# pybeem

Bibliothèque Python async pour l'API Beem Energy.

```bash
pip install beem-energy
```

```python
import asyncio

from beem_energy import BeemClient


async def main():
    async with BeemClient(
        email="vous@example.com",
        password="votre-mot-de-passe",
    ) as client:
        devices = await client.get_devices()
        batteries = await client.get_batteries()
        print(devices)
        print(batteries)


asyncio.run(main())
```

Le client peut aussi utiliser un token REST existant:

```python
client = BeemClient(access_token="token", user_id="123")
```

## Fonctionnalités

- authentification Beem et rafraîchissement automatique après expiration
- token MQTT JWT
- appareils, batteries, BeemBox et EnergySwitch
- snapshot normalisé regroupant les données REST
- données live et paramètres de contrôle des batteries
- changement des paramètres batterie et luminosité LED
- maintien du streaming REST batterie/EnergySwitch
- abonnement MQTT aux topics batterie et `brain`
- publication MQTT et commandes RPC EnergySwitch
- historique intraday pour production, consommation, injection et batteries

## Exemple complet

```python
import asyncio
from datetime import datetime, timezone

from beem_energy import BeemClient


async def main():
    async with BeemClient(
        email="vous@example.com",
        password="votre-mot-de-passe",
    ) as client:
        snapshot = await client.get_snapshot()
        print(snapshot)

        history = await client.get_history(
            "production",
            datetime(2026, 12, 1, tzinfo=timezone.utc),
            datetime(2026, 12, 2, tzinfo=timezone.utc),
        )
        print(history)

        battery_ids = [
            battery["id"]
            for battery in snapshot["batteries"]
            if battery.get("id")
        ]
        await client.keep_alive(battery_ids=battery_ids)


asyncio.run(main())
```

## Conserver les tokens entre deux démarrages

Pour éviter un login à chaque redémarrage (et les blocages HTTP 429 de Beem),
sauvegardez `client.tokens` et redonnez-les au constructeur :

```python
def save(tokens):
    stockage.write(tokens)  # access_token, user_id, rest_expires_at, mqtt_client_id, mqtt_token...

client = BeemClient(
    email, password,
    **stockage.read(),          # tokens sauvegardés la dernière fois
    on_tokens_updated=save,     # appelé après chaque login / nouveau token MQTT
    session=session_aiohttp,    # optionnel : session partagée
)
```

Après un HTTP 429, `BeemRateLimitError.retry_after` donne le délai à attendre
et `client.login_blocked_until` l'heure (timestamp Unix) du prochain essai.

## Identification auprès de Beem

Beem distingue son application des autres clients. pybeem envoie donc
`User-Agent: pybeem/<version>` sur chaque requête, et les appels `data-stream`
(`keep_alive()`, `ensure_*_streaming()`) utilisent un identifiant
`pybeem-stream-…` plutôt que celui de l'app. Une application peut s'identifier
plus précisément :

```python
client = BeemClient(
    email, password,
    user_agent="HomeAssistant/2026.12.0 beem_energy/1.0.0",
    stream_client_id="ha-stream-<entry_id>-<horodatage>",
)
```

## MQTT

Une `BeemMqttSession` garde une seule connexion pour écouter **et** publier,
se reconnecte toute seule et redemande un token MQTT si le broker le refuse.

```python
from beem_energy import (
    battery_status_topics,
    battery_topic,
    energy_switch_topics,
    parse_battery_message,
    parse_battery_status,
    parse_energy_switch_message,
)


async def on_message(topic, payload):
    if topic.startswith("battery/"):
        print(parse_battery_message(payload))  # solarPower, batteryPower, meterPower, soc...
    elif topic.endswith("/sys-status"):
        print(parse_battery_status(payload))  # isPoweredOn, MPPT tension/courant/puissance
    elif topic.startswith("brain/"):
        update = parse_energy_switch_message(topic, payload)
        if update:
            print(update.serial, update.channels)  # {0: {"power": -58.2, "voltage": 237.1...}}


battery = "RX7000PLUS..."  # serialNumber tel que renvoyé par l'API
session = client.mqtt_session(
    [battery_topic(battery), *battery_status_topics(battery), *energy_switch_topics("a0dd...")],
    on_message,
    on_connect=lambda: print("connecté"),
    on_disconnect=lambda: print("déconnecté"),
)
async with session:  # tourne en tâche de fond
    await client.keep_alive(battery_ids=[123], energy_switch_ids=[456])
    ...
```

Les topics MQTT sont sensibles à la casse : utilisez le `serialNumber` tel que
l'API le renvoie (`ensure_battery_streaming()` renvoie aussi le topic exact dans
`notificationTopic`). Comme l'app Beem, le flux live dure 30 minutes et doit
être prolongé avec `keep_alive()` ; l'identifiant client MQTT sert aussi
d'identifiant de flux.

Pendant que le flux est actif, l'EnergySwitch publie seul ses mesures
(`NotifyStatus` chaque seconde environ, totaux et enregistrement minute par
minute). `session.poll_energy_switch(serie)` reste possible pour forcer une
lecture.

## Données de la maison (endpoints de l'app)

```python
house = (await client.get_houses())[0]
devices = await client.get_house_devices(house["id"])  # canaux EnergySwitch nommés
mesures = await client.get_battery_last_known_data(123)  # puissances, SOC, totaux
statut = await client.get_energy_switch_status(456)
firmwares = parse_battery_firmwares(await client.get_battery_firmwares(123))
# {"global": "4.4.2", "data-logger": "4.1.2.5", "monitor": "233.05", "bms": "1.12", ...}

jours = await client.get_history(
    "house_active", date(2026, 12, 1), date(2026, 12, 7),
    house_id=house["id"], period="daily", data_source="battery",
)
```

`listen_mqtt(topics, callback)` reste disponible pour une simple écoute.

## Exceptions

- `BeemAuthError` : identifiants ou token refusés
- `BeemConnectionError` : réseau ou serveur Beem indisponible
  - `BeemRateLimitError` : HTTP 429 (`retry_after`)
  - `BeemDeviceTimeoutError` : l'appareil n'a pas répondu (HTTP 424)
- `BeemAPIError` : réponse inattendue (`status`)

Ce projet est indépendant de l'intégration Home Assistant.
