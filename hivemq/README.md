# HiveMQ Production TLS and Device Authentication

The local Docker Compose stack runs HiveMQ on `1883` for developer convenience. For production:

1. Create a Java keystore that contains the broker certificate.
2. Mount it into the HiveMQ container at `/opt/hivemq/conf/certs/hivemq.jks`.
3. Use `config.production.xml` as the broker config.
4. Enable per-device authentication with a HiveMQ security extension, LDAP/OIDC integration, or the HiveMQ Enterprise Security Extension.
5. Issue each physical sensor a unique MQTT client id and credentials.

Producer and bridge containers already support:

- `MQTT_TLS_ENABLED=true`
- `MQTT_PORT=8883`
- `MQTT_CA_CERT=/path/to/ca.crt`
- `MQTT_USERNAME`
- `MQTT_PASSWORD`
- `MQTT_QOS=1` or `MQTT_QOS=2`
