package partieD;

import java.util.*;

public class NoeudConsensus implements Runnable {
    final int id;          // non private : utilisé par SimulationConsensus
    final List<NoeudConsensus> autres;   // non private : utilisé par SimulationConsensus
    private final Random rand = new Random();
    private boolean leader = false;
    private Integer valeurChoisie = null;

    public NoeudConsensus(int id, List<NoeudConsensus> autres) {
        this.id = id;
        this.autres = autres;
    }

    public void setLeader(boolean leader) {
        this.leader = leader;
    }

    @Override
    public void run() {
        try {
            Thread.sleep(rand.nextInt(1000));
            if (leader) proposerValeur(rand.nextInt(100));
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

    private void proposerValeur(int valeur) {
        System.out.println("Leader " + id + " propose la valeur " + valeur);
        int votes = 1;
        for (NoeudConsensus n : autres) {
            if (rand.nextBoolean()) {
                votes++;
                System.out.println("→ Noeud " + n.id + " accepte la valeur " + valeur);
            } else {
                System.out.println("→ Noeud " + n.id + " rejette la proposition");
            }
        }

        if (votes > autres.size() / 2) {
            valeurChoisie = valeur;
            System.out.println("CONSENSUS atteint sur la valeur " + valeur + " (" + votes + " votes)");
        } else {
            System.out.println("Consensus échoué. Nouvelle tentative possible.");
        }
    }
}