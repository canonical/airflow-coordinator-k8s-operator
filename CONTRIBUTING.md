# Contributing

To make contributions to this charm, you'll need a working
[development setup](https://documentation.ubuntu.com/juju/3.6/howto/manage-your-deployment/#set-up-your-deployment-local-testing-and-development).

You can create an environment for development with `tox`:

```shell
tox devenv -e integration
source venv/bin/activate
```

## Testing

This project uses `tox` for managing test environments. There are some pre-configured environments
that can be used for linting and formatting code when you're preparing contributions to the charm:

```shell
tox run -e format        # update your code according to linting rules
tox run -e lint          # code style
tox run -e unit          # unit tests
tox run -e integration   # integration tests
tox                      # runs 'format', 'lint', and 'unit' environments
```

## Static analysis (TiCS)

The [TiCS workflow](.github/workflows/tics.yaml) runs unit tests with coverage and uploads a
TiCS QServer analysis for the `airflow-coordinator-k8s-operator` project. It runs on a
self-hosted TiCS runner:

- on every push to a `track/*` branch,
- on a schedule (1st and 15th of each month) on the default branch,
- on demand, from the Actions tab (**TiCS** → **Run workflow**, selecting a `track/*` branch) or with:

  ```shell
  gh workflow run tics.yaml --ref track/3.1
  ```

The workflow uses the Canonical organization-level `TICSAUTHTOKEN` secret; no repository-level
secret is needed. Results are published to the [TiCS viewer](https://canonical.tiobe.com/tiobeweb/TICS/).

## Build the charm

Build the charm in this git repository using:

```shell
charmcraft pack
```

<!-- You may want to include any contribution/style guidelines in this document>
