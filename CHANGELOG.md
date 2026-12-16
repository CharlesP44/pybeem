# Changelog

Ce projet suit le [versionnage sémantique](https://semver.org/lang/fr/) :
`1.0.1` pour un correctif, `1.1.0` pour une nouveauté, `2.0.0` pour un
changement qui casse la compatibilité.

## 1.0.0

Première version publique de `beem-energy`, client Python async pour l'API
Beem Energy.

### Fonctionnalités
- Authentification Beem, rafraîchissement automatique du token et
  conservation des tokens entre deux démarrages (`tokens`,
  `on_tokens_updated`).
- Respect des limites de l'API : `BeemRateLimitError` (HTTP 429) avec
  `retry_after`, et `login_blocked_until`.
- Maisons, appareils, batteries, BeemBox et EnergySwitch.
- `get_snapshot()` : snapshot normalisé regroupant les données REST.
- Données live, courbe de SOC, paramètres de contrôle et versions firmware des
  batteries ; changement des paramètres batterie et luminosité LED.
- Maintien du streaming REST batterie/EnergySwitch (`keep_alive()`,
  `ensure_*_streaming()`).
- `BeemMqttSession` : une connexion MQTT pour écouter et publier, avec
  reconnexion, topics batterie et `brain`, commandes RPC EnergySwitch.
- Historique intraday (production, consommation, injection, batteries).
- `BeemAPIError.api_message` : explication de Beem quand une requête est
  refusée.
- Identification auprès de Beem : `User-Agent: pybeem/<version>` et
  identifiant `pybeem-stream-…` pour les appels `data-stream`
  (personnalisables avec `user_agent` et `stream_client_id`).
