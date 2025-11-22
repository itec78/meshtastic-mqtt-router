try:
    from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2, telemetry_pb2, storeforward_pb2, paxcount_pb2, admin_pb2, remote_hardware_pb2, powermon_pb2
except ImportError:
    from meshtastic import mesh_pb2, mqtt_pb2, portnums_pb2, telemetry_pb2, storeforward_pb2, paxcount_pb2, admin_pb2, remote_hardware_pb2, powermon_pb2

import paho.mqtt.client as mqtt

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.backends import default_backend
import base64
import os
import re
import logging
import google.protobuf
import json
import time
from datetime import datetime
import base64
import random

from apscheduler.schedulers.background import BackgroundScheduler

import decode_pki_tool

logging.basicConfig(format="%(asctime)s: %(message)s", level=logging.DEBUG, datefmt="%H:%M:%S")
logging.getLogger("requests").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger('apscheduler').setLevel(logging.WARNING)


class MeshtasticMQTT:
    def __init__(self, conf = {}):

        self.mqtt_broker = conf.get("MqttServer") or "mqtt.meshtastic.org"
        self.mqtt_port = int(conf.get("MqttPort") or "1883")
        self.mqtt_username = conf.get("MqttUser") or "meshdev"
        self.mqtt_password = conf.get("MqttPassword") or "large4cats"
        self.subscribe_topic = conf.get("MqttTopic") or "msh/EU_868/#"

        self.router_long = conf.get("RouterLong")
        self.router_short = conf.get("RouterShort")
        self.router_id = conf.get("RouterID")
        self.router_topic = conf.get("RouterTopic")
        self.router_publickey = conf.get("RouterPublicKey")
        self.router_privatekey = conf.get("RouterPrivateKey")

        try:
            with open("data/lastheard.json", "r") as infile:
                self.lastheard = json.load(infile)
        except IOError:
            self.lastheard = {}

        try:
            with open("data/nodeinfo.json", "r") as infile:
                self.nodeinfo = json.load(infile)
        except IOError:
            self.nodeinfo = {}


        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="", clean_session=True, userdata=None)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.dup = {}
        
        self.chankeys = {
            "LongFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "LongSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "MediumFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "MediumSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortFast": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortSlow": "1PG7OiApB1nwvP+rz05pAQ==",
            "LongMod": "1PG7OiApB1nwvP+rz05pAQ==",
            "ShortTurbo": "1PG7OiApB1nwvP+rz05pAQ=="
        }

        self.notopics = ("msh", "msh/EU_868")
        


    def start(self):
        self.connect_mqtt()
        self.client.loop_forever()




    def connect_mqtt(self):
        logging.info("connect_mqtt")
        if not self.client.is_connected():
            while True:
                self.client.username_pw_set(self.mqtt_username, self.mqtt_password)
                logging.info(f"Connecting to MQTT broker at {self.mqtt_broker}...")
                try:
                    self.client.connect(self.mqtt_broker, self.mqtt_port, 60)
                    return
                except Exception as err:
                    logging.info(err)
                    time.sleep(10)
                    pass


    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.client.subscribe(self.subscribe_topic)
            logging.info(f"Connected to {self.mqtt_broker} on topic {self.subscribe_topic}")

            #Mando le mie info
            sched = BackgroundScheduler()
            sched.add_job(self.periodically_send_my_node_info, 'interval', next_run_time = datetime.now(), seconds = 60 * 30)
            sched.start()











    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            logging.info(f"Disconnected from MQTT broker with result code {str(reason_code)}")

    def on_message(self, client, userdata, msg):
        if not re.match("^msh/(.*/)*2/e", msg.topic):
            return()

        # logging.info("on_message")
        se = mqtt_pb2.ServiceEnvelope()

        try:
            se.ParseFromString(msg.payload)
            mp = se.packet
        except Exception as e:
            logging.debug(f"*** ServiceEnvelope: {str(e)}")
            return
        
        # qui ho from, to, id

        # ignora i pacchetti senza from, to e id
        if not (getattr(mp, "from") and getattr(mp, "to") and getattr(mp, "id")):
            logging.debug(f"*** NO from, to or id: {mp}")
            return
        

        i_topic = msg.topic
        i_short_topic = "/".join(msg.topic.split("/")[:-4])
        i_id = getattr(mp, "id")
        i_from = self.dec2hex(getattr(mp, "from"))
        i_to = self.dec2hex(getattr(mp, "to"))
        i_chan = se.channel_id #questo posso ricavarlo dal topic
        i_gateway = se.gateway_id #questo posso ricavarlo dal topic
        i_hopstart = getattr(mp, "hop_start")
        i_hoplimit = getattr(mp, "hop_limit")
        i_hops = i_hopstart - i_hoplimit

        
        # ignora i messaggi mandati da me stesso
        if i_gateway == self.router_id:
            return()


        # logging.info(", ".join(map(str,[i_from, i_to, i_chan, i_gateway, i_id, i_topic, i_protocol])))
        # logging.info(toDict(mp))

        # aggiungi il messaggio agli ultimi ricevuti
        # d1 = self.lastheard.get(i_from, {})
        # d2 = d1.get(i_short_topic, {})
        # d2[i_chan] = int(time.time())
        # d1[i_short_topic] = d2
        # self.lastheard[i_from] = d1
        self.lastheard.setdefault(i_from,{}).setdefault(i_short_topic,{}).setdefault(i_chan,{}).update({str(i_hops): int(datetime.now().timestamp())})


        # logging.info(json.dumps(l, indent=2))
        # logging.info(json.dumps(listen, indent=2))
        with open("data/lastheard.json", "w") as outfile:
            json.dump(self.lastheard, outfile, indent=2)


        # trova duplicati
        isdup = self.duplicated(getattr(mp, "id"))
        if isdup:
            return()


        if mp.HasField("encrypted") and not mp.HasField("decoded"):
            if se.channel_id == "PKI":
                if i_to == self.router_id:
                    self.decode_encrypted_pki(mp)

            else:
                key = self.chankeys.get(se.channel_id)
                if key:
                    self.decode_encrypted(mp, key)

        # qui ho portnum
        i_protocol = portnums_pb2.PortNum.Name(mp.decoded.portnum)
                
        msgjson = google.protobuf.json_format.MessageToDict(se)
        if mp.HasField("decoded"):
            if mp.decoded.portnum in (portnums_pb2.TEXT_MESSAGE_APP, portnums_pb2.RANGE_TEST_APP, portnums_pb2.DETECTION_SENSOR_APP):
                pl = None
                text_payload = mp.decoded.payload.decode("utf-8")
                msgjson["packet"]["decoded"]["payload"] = {"text" : text_payload}
            else:
                try:
                    pl = self.decode_payload(mp)
                    msgjson["packet"]["decoded"]["payload"] = google.protobuf.json_format.MessageToDict(pl)
                except Exception as e:
                    logging.debug(f"*** packet decode failed: {str(e)}")
                    pass




        # print ("")
        # print ("Service Envelope:")
        # print (se)
        # print ("")
        # print ("Message Packet:")
        # print (mp)
       
        
        # pacchetto totalmente decodificato
        
        # logging.info(msgjson)
        logging.info(", ".join(map(str,[i_from, i_to, i_chan, i_gateway, i_id, i_short_topic, i_protocol])))
        # self.client.publish("test/json", json.dumps(msgjson))




        # mi salvo tutti i nodeinfo
        if i_protocol == "NODEINFO_APP":
            self.nodeinfo[i_from] = google.protobuf.json_format.MessageToDict(pl)
            with open("data/nodeinfo.json", "w") as outfile:
                json.dump(self.nodeinfo, outfile, indent=2)



        # if self.dec2hex(getattr(mp, "from")) in ("!67746d08", "!57482bb0", "!abcd3596"):
        # print("Inoltro!")
        # print (msg.payload)
        # print(google.protobuf.json_format.MessageToDict(se))



        # da qui parte l'inoltro
        # controlla il destinatario da quali topic è stato ricevuto
        # ignora i messaggi per tutti
        if not (i_to == "!ffffffff"):
                                
            if not i_short_topic in self.notopics:
                for l in self.get_topics_by_id(i_to):
                    top, chan = l

                    # se c'è almeno un topic è diverso da quello ricevuto inoltralo
                    if not (top == i_short_topic):
                        if i_chan == "PKI":
                            chan = "PKI"

                        logging.info(f"    Inoltro il messaggio {i_id} dal canale {i_chan} {i_short_topic} al canale {chan} {top}")
                        self.forward_mesh_packet(mp, chan, top)

                    
        # # provo a forzare alcuni tipi di messaggi
        # joinednodes = ("!67746d08", "!57482bb0", "!abcd3596")
        # if i_to == "!ffffffff" and i_from in joinednodes and i_protocol in ("NODEINFO_APP", "TELEMETRY_APP", "POSITION_APP"):
        #     for dest in list(filter(lambda x : x != i_from, joinednodes)):
            
        #         if not i_short_topic in self.notopics:
        #             for l in self.get_topics_by_id(dest):
        #                 top, chan = l

        #                 # se c'è almeno un topic è diverso da quello ricevuto inoltralo
        #                 if not (top == i_short_topic):
        #                     if not (chan == "PKI"):
        #                         logging.info(f"    Inoltro il messaggio {i_id} dal canale {i_chan} {i_short_topic} al canale {chan} {top} destinatario {dest}")
        #                         self.forward_mesh_packet(mp, chan, top, dest)
       

        # rispondi quando mi chiedono le info
        if i_to == self.router_id and i_protocol == "NODEINFO_APP":
            msgid = random.getrandbits(32)
            for l in self.get_topics_by_id(i_from):
                top, chan = l
                self.send_my_node_info(msgid, i_from, chan, top, requestId = i_id)


        # fai cose quando ricevo un testo, ad esempio un echo
        if i_to == self.router_id and i_protocol == "TEXT_MESSAGE_APP":
            message_text = mp.decoded.payload.decode("utf-8")
            logging.info(f"    Ho ricevuto un messaggio da {i_from}: {message_text}")

            fr = None
            if message_text.lower().startswith("whois "):
                # ni = message_text.lower().split(" ")[1]
                # nid = self.nodeinfo.get(ni)
                # if nid:
                #     # mando le info

                #     user_payload = mesh_pb2.User()
                #     google.protobuf.json_format.ParseDict(nid, user_payload)
                #     user_payload = user_payload.SerializeToString()

                #     encoded_message = mesh_pb2.Data()
                #     encoded_message.portnum = portnums_pb2.NODEINFO_APP
                #     encoded_message.payload = user_payload
                #     encoded_message.want_response = False  # Request NodeInfo back
                #     fr = ni

                ni = message_text.lower().split(" ")[1]
                nid = self.nodeinfo.get(ni)

                if not nid:
                    # nodo sconosciuto
                    logging.info(f"    Nodo {ni} non trovato")
                    self.send_text_message(i_from, f"Nodo {ni} non trovato")
                    return()

                frid = self.nodeinfo.get(i_from)
                if frid:
                    # mando le info
                    user_payload = mesh_pb2.User()
                    google.protobuf.json_format.ParseDict(frid, user_payload)
                    user_payload = user_payload.SerializeToString()

                    encoded_message = mesh_pb2.Data()
                    encoded_message.portnum = portnums_pb2.NODEINFO_APP
                    encoded_message.payload = user_payload
                    encoded_message.want_response = True  # Request NodeInfo back

                    msgid = random.getrandbits(32)
                    for l in self.get_topics_by_id(ni):
                        top, chan = l

                        self.generate_mesh_packet(msgid, ni, chan, top, encoded_message, from_id=i_from)
                        logging.info(f"    Mando messaggio {msgid} sul canale {chan} {top}")

            else:
                # messaggio echo
                logging.info(f"    Rispondo al messaggio {i_id}")
                self.send_text_message(i_from, f"Echo: {message_text}")


                
                



    def send_text_message(self, destination_id, text_message):
        encoded_message = mesh_pb2.Data()
        encoded_message.portnum = portnums_pb2.TEXT_MESSAGE_APP
        encoded_message.payload = text_message.encode("utf-8")
        encoded_message.bitfield = 1

        msgid = random.getrandbits(32)
        for l in self.get_topics_by_id(destination_id):
            top, chan = l

            if self.nodeinfo.get(destination_id).get("publicKey"):
                chan = "PKI"
                self.generate_mesh_packet_pki(msgid, destination_id, top, encoded_message)
            else:
                self.generate_mesh_packet(msgid, destination_id, chan, top, encoded_message)

            logging.info(f"    Mando messaggio {msgid} sul canale {chan} {top}")







    def periodically_send_my_node_info(self):

        #cerco i topic che arrivano 
        to = []
        for i in list(self.lastheard.keys()):
            d = self.lastheard[i]
            for top in list(d.keys()):
                if not top in self.notopics:
                    for chan in list(d[top].keys()):
                        if chan in self.chankeys:
                            for hops in list(d[top][chan].keys()):
                                ti = d[top][chan][hops]
                                di = (datetime.now() - datetime.fromtimestamp(ti)).total_seconds() / 60
                                if di <= 1440:
                                    to.append([top,chan])

        to = [list(x) for x in set(tuple(x) for x in to)]
        
        #mando le mie info
        msgid = random.getrandbits(32)
        for l in to:
            top, chan = l
            self.send_my_node_info(msgid, "!ffffffff", chan, top)





    def send_my_node_info(self, message_id, destination_id, chan, top, want_response = False, requestId = None):
        """Send my node information to the specified destination."""

        logging.info(f"Sending NodeInfo Packet to {str(destination_id)} {chan} {top}")

        decoded_client_id = bytes(self.router_id, "utf-8")
        decoded_client_long = bytes(self.router_long, "utf-8")
        decoded_client_short = bytes(self.router_short, "utf-8")
        decoded_client_hw_model = 255
        decoded_client_macaddress = base64.b64decode(self.hex2base64(f"0000{self.router_id[1:]}"))
        decoded_client_publickey = base64.b64decode(self.router_publickey)

        user_payload = mesh_pb2.User()
        setattr(user_payload, "id", decoded_client_id)
        setattr(user_payload, "long_name", decoded_client_long)
        setattr(user_payload, "short_name", decoded_client_short)
        setattr(user_payload, "hw_model", decoded_client_hw_model)
        setattr(user_payload, "macaddr", decoded_client_macaddress)
        setattr(user_payload, "public_key", decoded_client_publickey)
        setattr(user_payload, "is_unmessagable", False)
  
        user_payload = user_payload.SerializeToString()

        encoded_message = mesh_pb2.Data()
        encoded_message.portnum = portnums_pb2.NODEINFO_APP
        encoded_message.payload = user_payload
        encoded_message.want_response = want_response  # Request NodeInfo back
        if requestId:
            encoded_message.request_id = requestId

        # print(encoded_message)
        self.generate_mesh_packet(message_id, destination_id, chan, top, encoded_message)







    def forward_mesh_packet(self, mp, channel, topic, dest = None):
        """Send a packet out over the mesh."""

        # mesh_packet = mesh_pb2.MeshPacket()
        # mesh_packet.CopyFrom(mp)

        # key = self.chankeys.get(channel)
        # mesh_packet.channel = self.generate_hash(channel, key)

        mesh_packet = mesh_pb2.MeshPacket()

        mesh_packet.id = getattr(mp, "id")
        setattr(mesh_packet, "from", getattr(mp, "from"))
        mesh_packet.to = getattr(mp, "to")
        mesh_packet.want_ack = getattr(mp, "want_ack")
        mesh_packet.hop_limit = getattr(mp, "hop_limit")
        mesh_packet.hop_start = getattr(mp, "hop_start")

        #questo per forzare l'invio di un pacchetto ad un utente specifico
        if dest:
            mesh_packet.to = self.hex2dec(dest)

        if channel == "PKI":
            mesh_packet.encrypted = getattr(mp, "encrypted")
        else:
            key = self.chankeys.get(channel)
            mesh_packet.channel = self.generate_hash(channel, key)

            if key == "":
                mesh_packet.decoded.CopyFrom(mp.decoded)
            else:
                mesh_packet.encrypted = self.encrypt_message(channel, key, mesh_packet, mp.decoded)




        service_envelope = mqtt_pb2.ServiceEnvelope()
        # service_envelope.packet.CopyFrom(mp)
        service_envelope.packet.CopyFrom(mesh_packet)
        service_envelope.channel_id = channel
        service_envelope.gateway_id = self.router_id
        # print (service_envelope)

        payload = service_envelope.SerializeToString()
        # print(payload)

        publish_topic = topic + "/2/e/" + channel + "/" + self.router_id    
        self.client.publish(publish_topic, payload)

        # ze = mqtt_pb2.ServiceEnvelope()
        # ze.ParseFromString(payload)

        # zmp = ze.packet
        # if zmp.HasField("encrypted") and not zmp.HasField("decoded"):
        #     key = self.chankeys.get(ze.channel_id)
        #     if key:
        #         self.decode_encrypted(zmp, key)
        # pl = self.decode_payload(zmp)
        
        # print(google.protobuf.json_format.MessageToDict(ze))

















    def generate_mesh_packet(self, message_id, destination_id, channel, topic, encoded_message, from_id = None):
        """Send a packet out over the mesh."""
        if not from_id:
            from_id = self.router_id
            
        mesh_packet = mesh_pb2.MeshPacket()

        # Use the global message ID and increment it for the next call
        mesh_packet.id = message_id

        setattr(mesh_packet, "from", self.hex2dec(from_id))
        mesh_packet.to = self.hex2dec(destination_id)
        mesh_packet.want_ack = False
        key = self.chankeys.get(channel)
        mesh_packet.channel = self.generate_hash(channel, key)
        mesh_packet.hop_limit = 3
        mesh_packet.hop_start = 3

        mesh_packet.encrypted = self.encrypt_message(channel, key, mesh_packet, encoded_message)

        service_envelope = mqtt_pb2.ServiceEnvelope()
        service_envelope.packet.CopyFrom(mesh_packet)
        service_envelope.channel_id = channel
        service_envelope.gateway_id = self.router_id
        # print (service_envelope)

        payload = service_envelope.SerializeToString()

        publish_topic = topic + "/2/e/" + channel + "/" + self.router_id
        self.client.publish(publish_topic, payload)




    def generate_mesh_packet_pki(self, message_id, destination_id, topic, encoded_message):
        """Send a packet out over the mesh."""
        channel = "PKI"
        from_id = self.router_id

        mesh_packet = mesh_pb2.MeshPacket()

        # Use the global message ID and increment it for the next call
        mesh_packet.id = message_id

        setattr(mesh_packet, "from", self.hex2dec(from_id))
        mesh_packet.to = self.hex2dec(destination_id)
        mesh_packet.want_ack = False
        mesh_packet.hop_limit = 3
        mesh_packet.hop_start = 3


        private_key_a = self.router_privatekey
        public_key_b = self.nodeinfo.get(destination_id).get("publicKey")

        private_key_a_bytes = base64.b64decode(private_key_a)
        public_key_b_bytes = base64.b64decode(public_key_b)
        message_bytes = encoded_message.SerializeToString()
        from_node = self.hex2dec(from_id)
        packet_id = message_id

        # mesh_packet.encrypted = self.encrypt_message(channel, key, mesh_packet, encoded_message)
        mesh_packet.encrypted = decode_pki_tool.encrypt_direct_message(private_key_a_bytes, public_key_b_bytes, message_bytes, from_node, packet_id)

        service_envelope = mqtt_pb2.ServiceEnvelope()
        service_envelope.packet.CopyFrom(mesh_packet)
        service_envelope.channel_id = channel
        service_envelope.gateway_id = self.router_id
        # print (service_envelope)

        payload = service_envelope.SerializeToString()

        publish_topic = topic + "/2/e/" + channel + "/" + self.router_id
        self.client.publish(publish_topic, payload)







    def encrypt_message(self, channel, key, mesh_packet, encoded_message):
        """Encrypt a message."""

        mesh_packet.channel = self.generate_hash(channel, key)
        key_bytes = base64.b64decode(key.encode('ascii'))

        # print (f"id = {mesh_packet.id}")
        # nonce_packet_id = mesh_packet.id.to_bytes(8, "little")
        # nonce_from_node = node_number.to_bytes(8, "little")
        nonce_packet_id = getattr(mesh_packet, "id").to_bytes(8, "little")
        nonce_from_node = getattr(mesh_packet, "from").to_bytes(8, "little")

        # Put both parts into a single byte array.
        nonce = nonce_packet_id + nonce_from_node

        cipher = Cipher(algorithms.AES(key_bytes), modes.CTR(nonce), backend=default_backend())
        encryptor = cipher.encryptor()
        encrypted_bytes = encryptor.update(encoded_message.SerializeToString()) + encryptor.finalize()

        return encrypted_bytes








    def generate_hash(self, name: str, key: str) -> int:
        replaced_key = key.replace('-', '+').replace('_', '/')
        key_bytes = base64.b64decode(replaced_key.encode('utf-8'))
        h_name = self.xor_hash(bytes(name, 'utf-8'))
        h_key = self.xor_hash(key_bytes)
        result: int = h_name ^ h_key
        return result

    def xor_hash(self, data: bytes) -> int:
        """Return XOR hash of all bytes in the provided string."""

        result = 0
        for char in data:
            result ^= char
        return result

    def decode_encrypted(self, mp, key):
            
            try:
                # Convert key to bytes
                key_bytes = base64.b64decode(key.encode('ascii'))
        
                nonce_packet_id = getattr(mp, "id").to_bytes(8, "little")
                nonce_from_node = getattr(mp, "from").to_bytes(8, "little")

                # Put both parts into a single byte array.
                nonce = nonce_packet_id + nonce_from_node

                cipher = Cipher(algorithms.AES(key_bytes), modes.CTR(nonce), backend=default_backend())
                decryptor = cipher.decryptor()
                decrypted_bytes = decryptor.update(getattr(mp, "encrypted")) + decryptor.finalize()

                data = mesh_pb2.Data()
                data.ParseFromString(decrypted_bytes)
                mp.decoded.CopyFrom(data)

            except Exception as e:

                # logging.debug(f"failed to decrypt: \n{mp}")
                logging.debug(f"*** Decryption failed: {str(e)}")
                return

    def decode_encrypted_pki(self, mp):
            # try:
            private_key_a = self.router_privatekey
            public_key_b = self.nodeinfo.get(self.dec2hex(getattr(mp, "from"))).get("publicKey")

            private_key_a_bytes = base64.b64decode(private_key_a)
            public_key_b_bytes = base64.b64decode(public_key_b)
            message_bytes = getattr(mp, "encrypted")
            from_node = getattr(mp, "from")
            packet_id = getattr(mp, "id")

            decrypted_bytes = decode_pki_tool.decrypt_direct_message(private_key_a_bytes, public_key_b_bytes, message_bytes, from_node, packet_id)

            data = mesh_pb2.Data()
            data.ParseFromString(decrypted_bytes)
            mp.decoded.CopyFrom(data)

            # except Exception as e:

            #     # logging.debug(f"failed to decrypt: \n{mp}")
            #     logging.debug(f"*** Decryption failed: {str(e)}")
            #     return

    def decode_payload(self, mp):
        pl = None
        match mp.decoded.portnum:

            case portnums_pb2.NODEINFO_APP:
                pl = mesh_pb2.User()

            case portnums_pb2.POSITION_APP:
                pl = mesh_pb2.Position()

            case portnums_pb2.NEIGHBORINFO_APP:
                pl = mesh_pb2.NeighborInfo()

            case portnums_pb2.TELEMETRY_APP:
                pl = telemetry_pb2.Telemetry()

            case portnums_pb2.TRACEROUTE_APP:
                pl = mesh_pb2.RouteDiscovery()

            case portnums_pb2.ROUTING_APP:
                pl = mesh_pb2.Routing()

            case portnums_pb2.STORE_FORWARD_APP:
                pl = storeforward_pb2.StoreAndForward()

            case portnums_pb2.ADMIN_APP:
                pl = admin_pb2.AdminMessage()

            case portnums_pb2.REMOTE_HARDWARE_APP:
                pl = remote_hardware_pb2.HardwareMessage()

            case portnums_pb2.SIMULATOR_APP:
                pl = mesh_pb2.Compressed()
            
            case portnums_pb2.WAYPOINT_APP:
                pl = mesh_pb2.Waypoint()

            case portnums_pb2.PAXCOUNTER_APP:
                pl = paxcount_pb2.Paxcount()

            case portnums_pb2.STORE_FORWARD_APP:
                pl = storeforward_pb2.StoreAndForward()
            
            case portnums_pb2.NEIGHBORINFO_APP: 
                pl = mesh_pb2.NeighborInfo()

            case portnums_pb2.MAP_REPORT_APP:
                pl = mqtt_pb2.MapReport()

            case portnums_pb2.POWERSTRESS_APP:
                pl = powermon_pb2.PowerStressMessage()

            # portnums_pb2.TEXT_MESSAGE_APP: text
            # portnums_pb2.RANGE_TEST_APP: text
            # portnums_pb2.DETECTION_SENSOR_APP: text

            case _:
                logging.info(f"*** Packet type not found: {mp.decoded.portnum}")

        try:
            pl.ParseFromString(mp.decoded.payload)
        except Exception as e:
            logging.info(f"*** {portnums_pb2.PortNum.Name(mp.decoded.portnum)}: {str(e)}")

        return(pl)




    def dec2hex(self, code):
        return('!' + hex(code)[2:].zfill(8))
    
    def hex2dec(self, code):
        return(int(code[1:], 16))
    
    def base642hex(self, code):
        return(hex(int.from_bytes(base64.b64decode(code), "big"))[2:].zfill(12))
    
    def hex2base64(self, code):
        return(base64.b64encode(int(code, 16).to_bytes(6, "big")).decode("utf-8"))

    def duplicated(self, key):
        dt = datetime.now()
        dup = self.dup

        # clean old data
        for k in list(dup.keys()):
            if (dt - dup[k]).total_seconds() > 60:
                del dup[k]

        if not dup.get(key):
            dup[key] = dt
            return(False)

        return(True)
        




    def get_topics_by_id(self, nodeid):
        d = self.lastheard.get(nodeid, {})
        tc = []
        for top in list(d.keys()):
            if not top in self.notopics:
                    
                for chan in list(d[top].keys()):
                    if chan in self.chankeys:

                        for hops in list(d[top][chan].keys()):
                            if int(hops) <= 3:

                                ti = d[top][chan][hops]
                                di = (datetime.now() - datetime.fromtimestamp(ti)).total_seconds() / 60
                                if di <= 180:
                                    tc.append([top,chan])
                                    # logging.debug([top, chan, hops, ti, di])

        tc = [list(x) for x in set(tuple(x) for x in tc)]

        return(tc)







if __name__ == "__main__":

    config = {}
    config["MqttServer"] = os.environ.get("MQTT_SERVER")
    config["MqttPort"] = os.environ.get("MQTT_PORT")
    config["MqttUser"] = os.environ.get("MQTT_USER")
    config["MqttPassword"] = os.environ.get("MQTT_PASSWORD")
    config["MqttTopic"] = os.environ.get("MQTT_TOPIC")
    config["RouterLong"] = os.environ.get("ROUTER_LONG")
    config["RouterShort"] = os.environ.get("ROUTER_SHORT")
    config["RouterID"] = os.environ.get("ROUTER_ID")
    config["RouterTopic"] = os.environ.get("ROUTER_TOPIC")
    config["RouterPublicKey"] = os.environ.get("ROUTER_PUBLICKEY")
    config["RouterPrivateKey"] = os.environ.get("ROUTER_PRIVATEKEY")

    cli = MeshtasticMQTT(config)
    cli.start()
