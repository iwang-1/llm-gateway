pipeline {
    agent any
    options { timeout(time: 20, unit: 'MINUTES') }
    stages {
        stage('Install') {
            steps { sh 'python3 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt -r console/requirements.txt' }
        }
        stage('Test') {
            steps { sh '.venv/bin/python -m pytest -q --junitxml=test-results.xml' }
            post { always { junit 'test-results.xml' } }
        }
        stage('Check chart') {
            steps { sh 'helm lint deploy/helm/llm-gateway && helm template gw deploy/helm/llm-gateway >/dev/null' }
        }
    }
}
