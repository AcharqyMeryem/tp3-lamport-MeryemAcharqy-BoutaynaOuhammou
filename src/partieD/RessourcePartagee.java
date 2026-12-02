package partieD;

public class RessourcePartagee {
    private int valeur = 0;

    public synchronized void incrementer(String nom) {
        valeur++;
        System.out.println(nom + " modifie la ressource. Nouvelle valeur = " + valeur);
    }

    public int getValeur() {
        return valeur;
    }
}