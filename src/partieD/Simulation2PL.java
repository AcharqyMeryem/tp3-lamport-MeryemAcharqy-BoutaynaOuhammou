package partieD;

public class Simulation2PL {
    public static void main(String[] args) {
        RessourcePartagee ressource = new RessourcePartagee();
        GestionVerrou gestion = new GestionVerrou();

        Thread t1 = new Thread(new Transaction("T1", ressource, gestion));
        Thread t2 = new Thread(new Transaction("T2", ressource, gestion));

        t1.start();
        t2.start();
    }
}