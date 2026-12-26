package com.altanarmagan.datalake.infra;

import software.amazon.awscdk.App;
import software.amazon.awscdk.StackProps;

/** CDK app. Build the Lambda jar first (mvn package), then run `cdk deploy` in this folder. */
public final class InfraApp {

    private InfraApp() {
    }

    public static void main(String[] args) {
        App app = new App();
        Object rate = app.getNode().tryGetContext("max_reject_rate");
        new DataLakeStack(app, "SalesDataLake", StackProps.builder().build(), rate == null ? "0.2" : rate.toString());
        app.synth();
    }
}
