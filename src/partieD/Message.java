package partieD;

class Message {
    String type; // "PROPOSE" ou "ACCEPT"
    int valeur;
    int emetteur;

    Message(String type, int valeur, int emetteur) {
        this.type = type;
        this.valeur = valeur;
        this.emetteur = emetteur;
    }
}