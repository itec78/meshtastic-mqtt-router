Route mqtt packets between different topics and channels.

Routes only packets sent to single user, including nodeinfo, position and text messages.

A virtual node is included, that can answer to messages and send nodeinfo using command "Whois \[nodeid\]" 

### Docker

Clone this repo and then add this to your `docker-compose.yml` file:

```yaml
  meshtastic-mqtt-router:
    build: ./meshtastic-mqtt-router
    container_name: meshtastic-mqtt-router
    environment:
    - MQTT_SERVER=mqtt.example.com
    - MQTT_PORT=1883
    - MQTT_USER=user
    - MQTT_PASSWORD=pass
    - MQTT_TOPIC=msh/#
    - ROUTER_LONG=Router
    - ROUTER_SHORT=ROU
    - ROUTER_ID=!12345678
    - ROUTER_TOPIC=msh/router
    - ROUTER_PUBLICKEY=publickey
    - ROUTER_PRIVATEKEY=privatekey
    volumes:
    - /containers/meshtastic-mqtt-router/data:/app/data
    restart: unless-stopped
  ```
