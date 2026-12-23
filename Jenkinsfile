
pipeline {
    agent any

    options {
        timestamps()
        disableConcurrentBuilds()
        timeout(time: 45, unit: 'MINUTES')
        skipDefaultCheckout(true)

        buildDiscarder(
            logRotator(
                numToKeepStr: '20',
                artifactNumToKeepStr: '5'
            )
        )
    }

    environment {
        COMPOSE_FILE = 'deploy/server/docker-compose.yml'
        ENV_CREDENTIAL_ID = 'observa-development-env'
        GO_VERSION = '1.27.3'
    }

    stages {

        stage('Checkout') {
            steps {
                checkout scm

                script {
                    env.GIT_COMMIT_SHORT =
                        sh(
                            script: 'git rev-parse --short HEAD',
                            returnStdout: true
                        ).trim()
                }

                echo "Building commit: ${env.GIT_COMMIT_SHORT}"
            }
        }

        stage('Validate Toolchain') {
            steps {
                sh '''
                    set -eu

                    echo "Checking Go..."
                    go version

                    echo "Checking Docker..."
                    docker version

                    echo "Checking Docker Compose..."
                    docker compose version

                    echo "Checking Python..."
                    python3 --version

                    echo "Checking required files..."
                    test -f Dockerfile
                    test -f go.work
                    test -f deploy/server/docker-compose.yml
                    test -f deploy/gateway/envoy.yaml
                '''
            }
        }

        stage('Go Tests') {
            steps {
                sh '''
                    set -eu

                    modules="
                    libs/eventcontract
                    services/ingestion
                    services/processing-consumer
                    services/observa-query-service
                    "

                    for module in $modules; do
                        echo "Testing module: $module"

                        (
                            cd "$module"
                            go test ./...
                        )
                    done
                '''
            }
        }

        stage('Go Vet') {
            steps {
                sh '''
                    set -eu

                    modules="
                    libs/eventcontract
                    services/ingestion
                    services/processing-consumer
                    services/observa-query-service
                    "

                    for module in $modules; do
                        echo "Running go vet: $module"

                        (
                            cd "$module"
                            go vet ./...
                        )
                    done
                '''
            }
        }

        stage('Event Contract Validation') {
            steps {
                sh '''
                    set -eu

                    python3 -m venv .venv

                    .venv/bin/pip install \
                        --disable-pip-version-check \
                        -r requirements-dev.txt

                    .venv/bin/python \
                        scripts/validate_event_schemas.py
                '''
            }
        }

        stage('Deployment Configuration Validation') {
            steps {
                withCredentials([
                    file(
                        credentialsId: 'observa-development-env',
                        variable: 'OBSERVA_ENV_FILE'
                    )
                ]) {
                    sh '''
                        set -eu

                        echo "Checking deployment files..."

                        test -f deploy/server/configs/ingestion.development.json
                        test -f deploy/server/configs/processing-consumer.dev.json
                        test -f deploy/server/configs/observa-query-service.dev.json

                        test -f deploy/server/rate-limit/Dockerfile
                        test -f deploy/server/rate-limit/config.yaml.tmpl

                        test -f deploy/server/kafka/topics.yaml

                        test -f deploy/server/polaris/Dockerfile
                        test -f deploy/server/polaris/setup-catalog.sh
                        test -f deploy/server/polaris/create-polaris-schema.sql

                        test -f deploy/server/clickhouse/001-normalized-events.sql
                        test -f deploy/gateway/envoy.yaml

                        echo "Validating Compose configuration..."

                        docker compose \
                            --env-file "$OBSERVA_ENV_FILE" \
                            -f "$COMPOSE_FILE" \
                            config --quiet

                        echo "Compose configuration is valid."
                    '''
                }
            }
        }

        stage('Build Images') {
            steps {
                withCredentials([
                    file(
                        credentialsId: 'observa-development-env',
                        variable: 'OBSERVA_ENV_FILE'
                    )
                ]) {
                    sh '''
                        set -eu

                        docker compose \
                            --env-file "$OBSERVA_ENV_FILE" \
                            -f "$COMPOSE_FILE" \
                            build --pull
                    '''
                }
            }
        }

        stage('Deploy Development') {
            steps {
                withCredentials([
                    file(
                        credentialsId: 'observa-development-env',
                        variable: 'OBSERVA_ENV_FILE'
                    )
                ]) {
                    sh '''
                        set -eu

                        echo "Deploying Observa development stack..."

                        docker compose \
                            --env-file "$OBSERVA_ENV_FILE" \
                            -f "$COMPOSE_FILE" \
                            up -d \
                            --wait \
                            --wait-timeout 300

                        echo "Deployment command completed."
                    '''
                }
            }
        }

        stage('Deployment Verification') {
            steps {
                withCredentials([
                    file(
                        credentialsId: 'observa-development-env',
                        variable: 'OBSERVA_ENV_FILE'
                    )
                ]) {
                    sh '''
                        set -eu

                        echo "Checking container status..."

                        docker compose \
                            --env-file "$OBSERVA_ENV_FILE" \
                            -f "$COMPOSE_FILE" \
                            ps

                        echo "Checking Envoy gateway..."

                        curl \
                            --fail \
                            --silent \
                            --show-error \
                            --insecure \
                            --retry 12 \
                            --retry-delay 5 \
                            --retry-connrefused \
                            https://127.0.0.1:8443/health/ready

                        echo
                        echo "Observa gateway readiness verified."
                    '''
                }
            }
        }
    }

    post {
        success {
            echo """
            Observa development deployment succeeded.
            Commit: ${env.GIT_COMMIT_SHORT}
            Build: ${env.BUILD_NUMBER}
            """
        }

        failure {
            echo 'Observa pipeline failed. Collecting deployment diagnostics.'

            node {
                withCredentials([
                    file(
                        credentialsId: 'observa-development-env',
                        variable: 'OBSERVA_ENV_FILE'
                    )
                ]) {
                    sh '''
                        docker compose \
                            --env-file "$OBSERVA_ENV_FILE" \
                            -f "$COMPOSE_FILE" \
                            ps -a || true
                    '''
                }
            }
        }

        always {
            echo 'Pipeline execution finished.'
        }
    }
}
