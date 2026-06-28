package org.globaltrust.bank.fraud;

import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
public class SaltingConfig  implements Serializable {
    private static final long serialVersionUID = 1L;

    private int lowSkewbuckets;
    private int mediumSkewBuskets;
    private int highSkewBuckets;
    private int criticalSkewBuckets;
    private boolean autoDetectSkew;

    public SaltingConfig() {
        this.lowSkewbuckets = 4;
        this.mediumSkewBuskets = 8;
        this.highSkewBuckets = 16;
        this.criticalSkewBuckets = 32;
        this.autoDetectSkew = true;
    }

    public static Builder builder(){
        return new Builder();
    }

    public static class Builder{
        private final SaltingConfig config = new SaltingConfig();

        public Builder lowSkewbuckets(int low){
            config.setLowSkewbuckets(low);
            return this;
        }
        public Builder mediumSkewBuskets(int med){
            config.setMediumSkewBuskets(med);
            return this;
        }
        public Builder highSkewBuckets(int high){
            config.setHighSkewBuckets(high);
            return this;
        }
        public Builder criticalSkewBuckets(int cr){
            config.setCriticalSkewBuckets(cr);
            return this;
        }
        public Builder autoDetectSkew(boolean flag){
            config.setAutoDetectSkew(flag);
            return this;
        }
        public SaltingConfig build(){
            return config;
        }
    }

}
