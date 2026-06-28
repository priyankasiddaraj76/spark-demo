package org.globaltrust.bank.reconciliation;

import lombok.Getter;
import lombok.Setter;

import javax.swing.plaf.BorderUIResource;
import java.io.Serializable;

@Getter
@Setter
public class ReconciliationConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String appName;
    private String master;
    private int shufflePartitions;
    private JoinStrategyConfig joinStrategyConfig;
    private String outputPath;

    public ReconciliationConfig() {
        this.appName = "CustomerReconciliationEngine";
        this.master = "local[*]";
        this.shufflePartitions = 200;
        this.joinStrategyConfig = new JoinStrategyConfig();
        this.outputPath = "output/reconciliation";
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final ReconciliationConfig config = new ReconciliationConfig();

        public Builder appName(String name){
            config.setAppName(name);
            return this;
        }

        public Builder master(String ms){
            config.setMaster(ms);
            return this;
        }

        public Builder shufflePartitions(int pt){
            config.setShufflePartitions(pt);
            return this;
        }

        public Builder joinStrategyConfig(JoinStrategyConfig config1){
            config.setJoinStrategyConfig(config1);
            return this;
        }

        public Builder outputPath(String path){
            config.setOutputPath(path);
            return this;
        }

        public ReconciliationConfig build(){
            return config;
        }
    }
}
