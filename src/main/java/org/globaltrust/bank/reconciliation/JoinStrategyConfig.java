package org.globaltrust.bank.reconciliation;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class JoinStrategyConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private long broadcastThresholdBytes;
    private long shuffleHashJoinMaxBytes;
    private boolean preferSortMergeJoin;
    private int shufflePartition;

    public JoinStrategyConfig() {
        this.broadcastThresholdBytes = 10L * 1024 *1024;
        this.shuffleHashJoinMaxBytes = 1L * 1024 * 1024 *1024;
        this.preferSortMergeJoin = true;
        this.shufflePartition = 200;
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final JoinStrategyConfig config = new JoinStrategyConfig();

        public Builder broadcastThresholdBytes(long bytes){
            config.setBroadcastThresholdBytes(bytes);
            return this;
        }

        public Builder shuffleHashJoinMaxBytes(long bytes){
            config.setShuffleHashJoinMaxBytes(bytes);
            return this;
        }

        public Builder preferSortMergeJoin(boolean prefer){
            config.setPreferSortMergeJoin(prefer);
            return this;
        }

        public Builder shufflePartition(int partition){
            config.setShufflePartition(partition);
            return this;
        }

        public JoinStrategyConfig build(){
            return config;
        }
    }
}
