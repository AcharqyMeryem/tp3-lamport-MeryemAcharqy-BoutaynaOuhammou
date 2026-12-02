package partieD;

import java.util.*;

public class SimulationConsensus {
    public static void main(String[] args) {
        List<NoeudConsensus> noeuds = new ArrayList<>();
        for (int i = 0; i < 5; i++) noeuds.add(new NoeudConsensus(i, new ArrayList<>()));

        for (NoeudConsensus n : noeuds) {
            List<NoeudConsensus> autres = new ArrayList<>(noeuds);
            autres.remove(n);
            n.setLeader(n.id == 0); // Le noeud 0 est le leader
            n.autres.addAll(autres);
        }

        for (NoeudConsensus n : noeuds) new Thread(n).start();
    }
}