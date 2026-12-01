import json
import os
import sys
import time

import mysql.connector
import paho.mqtt.client as mqtt


# ============================================================
# CONFIGURATION
# ============================================================

MQTT_BROKER = "localhost"
MQTT_PORT = 8883
MQTT_USERNAME = "maison_user"
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

MQTT_CA_CERT = r"C:\Program Files\mosquitto\certs\ca.crt"
MQTT_TOPIC = "maison/capteurs/#"

MYSQL_CONFIG = {
    "host": "localhost",
    "user": "root",
    "password": "root",  # À remplacer idéalement par une variable d'environnement
    "database": "maison_intelligente",
}

# Mesures attendues pour chaque capteur
mesures_attendues = {
    "BME680": ["temperature", "humidite", "pression"],
    "HC-SR04": ["distance"],
}

# Vérification des topics autorisés pour chaque capteur
topics_capteurs = {
    "BME680": "maison/capteurs/environnement",
    "HC-SR04": "maison/capteurs/distance",
}


# ============================================================
# CONNEXION MYSQL
# ============================================================

connexion = None
curseur = None


def connecter_mysql():
    """Ouvre une connexion MySQL et crée un curseur."""
    global connexion, curseur

    try:
        if connexion is not None and connexion.is_connected():
            try:
                curseur.close()
            except mysql.connector.Error:
                pass
            curseur = connexion.cursor()
            return True

        connexion = mysql.connector.connect(**MYSQL_CONFIG)
        curseur = connexion.cursor()
        print("Connexion MySQL réussie.")
        return True

    except mysql.connector.Error as erreur:
        print("Connexion MySQL impossible :", erreur)
        connexion = None
        curseur = None
        return False


def reconnecter_mysql():
    """Vérifie la connexion MySQL et tente de la rétablir si nécessaire."""
    global connexion, curseur

    try:
        if connexion is None or not connexion.is_connected():
            print("Connexion MySQL perdue. Tentative de reconnexion...")

            if connexion is not None:
                try:
                    connexion.close()
                except mysql.connector.Error:
                    pass

            connexion = mysql.connector.connect(**MYSQL_CONFIG)
            curseur = connexion.cursor()
            print("Reconnexion MySQL réussie !")
        else:
            try:
                connexion.ping(reconnect=True, attempts=3, delay=2)
            except mysql.connector.Error:
                connexion = mysql.connector.connect(**MYSQL_CONFIG)
                curseur = connexion.cursor()

        if curseur is None:
            curseur = connexion.cursor()

        return True

    except mysql.connector.Error as erreur:
        print("Impossible de se reconnecter à MySQL :", erreur)
        return False


# ============================================================
# TRAITEMENT DES MESSAGES MQTT
# ============================================================

def on_message(client, userdata, msg):
    global connexion, curseur

    # Décodage du JSON reçu
    try:
        message = json.loads(msg.payload.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        print("Erreur : le message reçu n'est pas un JSON valide.")
        return

    if not isinstance(message, dict):
        print("Erreur : le message doit être un objet JSON.")
        return

    # Vérification du nom du capteur
    capt_nom = message.get("capteur")

    if not isinstance(capt_nom, str):
        print("Erreur : nom du capteur manquant ou invalide.")
        return

    # Vérification du topic MQTT
    if capt_nom not in topics_capteurs:
        print("Configuration des mesures inconnue :", capt_nom)
        return

    if msg.topic != topics_capteurs[capt_nom]:
        print("Erreur : topic incorrect pour", capt_nom)
        return

    # Vérification de la connexion MySQL
    if not reconnecter_mysql():
        print("Message non enregistré : MySQL indisponible.")
        return

    try:
        # Recherche du capteur dans la base de données
        requete_recherche = "SELECT id FROM capteurs WHERE nom = %s"
        curseur.execute(requete_recherche, (capt_nom,))
        resultat = curseur.fetchone()

        if resultat is None:
            print("Capteur inconnu dans MySQL :", capt_nom)
            return

        capteur_id = resultat[0]

        requete_mesure = """
            INSERT INTO mesures(capteur_id, type_mesure, valeur, date_mesure)
            VALUES (%s, %s, %s, NOW())
        """

        requete_evenement = """
            INSERT INTO evenements(
                capteur_id, type_evenement, description, date_evenement
            )
            VALUES (%s, %s, %s, NOW())
        """

        print("\nMessage reçu sur", msg.topic)

        for cle, valeur in message.items():
            print(cle, ":", valeur)

        # Détection des mesures manquantes
        for mesure in mesures_attendues[capt_nom]:
            if mesure not in message:
                print("Mesure manquante :", mesure)

                description = (
                    capt_nom + " n'a pas transmis la mesure " + mesure
                )

                curseur.execute(
                    requete_evenement,
                    (capteur_id, "mesure_manquante", description),
                )

        # Insertion des mesures reçues
        for cle, valeur in message.items():
            if cle not in mesures_attendues[capt_nom]:
                if cle != "capteur":
                    print("Champ inattendu ignoré :", cle)
                continue

            # Vérification de la valeur numérique
            if isinstance(valeur, bool) or not isinstance(valeur, (int, float)):
                print("Valeur invalide pour", cle, ":", valeur)
                continue

            curseur.execute(
                requete_mesure,
                (capteur_id, cle, valeur),
            )

        connexion.commit()
        print("Insertion effectuée dans MySQL !")

    except mysql.connector.Error as erreur:
        print("Erreur MySQL :", erreur)

        if connexion is not None:
            try:
                connexion.rollback()
                print("Transaction annulée.")
            except mysql.connector.Error as erreur_rollback:
                print("Impossible d'annuler la transaction :", erreur_rollback)


# ============================================================
# CALLBACKS MQTT
# ============================================================

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("Connexion MQTT sécurisée réussie (TLS, port 8883).")
        client.subscribe(MQTT_TOPIC)
        print("Abonné au topic :", MQTT_TOPIC)
    else:
        print("Échec de connexion MQTT. Code :", reason_code)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print("Déconnexion MQTT. Code :", reason_code)


# ============================================================
# DEMARRAGE DU PROGRAMME
# ============================================================

def main():
    if not MQTT_PASSWORD:
        print(
            "Erreur : la variable d'environnement MQTT_PASSWORD n'est pas définie."
        )
        print('Dans CMD, exécute : set MQTT_PASSWORD=ton_mot_de_passe')
        sys.exit(1)

    if not os.path.isfile(MQTT_CA_CERT):
        print("Certificat CA introuvable :", MQTT_CA_CERT)
        sys.exit(1)

    # Connexion MySQL au démarrage
    if not connecter_mysql():
        print("Le programme s'arrête car MySQL est inaccessible.")
        sys.exit(1)

    # Création du client MQTT (API Paho v2)
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="backend_maison_intelligente",
    )

    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

    # Activation de TLS et vérification du certificat du broker
    client.tls_set(ca_certs=MQTT_CA_CERT)

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    print("Connexion au broker MQTT sécurisé...")
    print("Broker :", MQTT_BROKER, "| Port :", MQTT_PORT)

    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        print("En attente de données des capteurs...")
        client.loop_forever()

    except (mqtt.MQTTException, OSError) as erreur:
        print("Erreur de connexion ou de fonctionnement MQTT :", erreur)

    finally:
        try:
            client.disconnect()
        except mqtt.MQTTException:
            pass

        global connexion, curseur
        if curseur is not None:
            try:
                curseur.close()
            except mysql.connector.Error:
                pass

        if connexion is not None:
            try:
                connexion.close()
            except mysql.connector.Error:
                pass

        print("Backend arrêté.")


if __name__ == "__main__":
    main()
