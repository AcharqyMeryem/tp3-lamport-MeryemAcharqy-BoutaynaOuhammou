package partieD;

public class Transaction implements Runnable {
    private final String nom;
    private final RessourcePartagee ressource;
    private final GestionVerrou gestion;

    public Transaction(String nom, RessourcePartagee ressource, GestionVerrou gestion) {
        this.nom = nom;
        this.ressource = ressource;
        this.gestion = gestion;
    }

    @Override
    public void run() {
        try {
            gestion.verrouiller(nom);
            Thread.sleep(500); // simulation du travail
            ressource.incrementer(nom);
        } catch (InterruptedException e) {
            e.printStackTrace();
        } finally {
            gestion.deverrouiller(nom);
        }
    }
}