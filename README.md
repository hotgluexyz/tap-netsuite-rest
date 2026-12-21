# tap-netsuite-rest

`tap-netsuite-rest` is a Singer tap for NetSuite.

Built with the [Meltano Tap SDK](https://sdk.meltano.com) for Singer Taps.

## Installation

- [ ] `Developer TODO:` Update the below as needed to correctly describe the install procedure. For instance, if you do not have a PyPi repo, or if you want users to directly install from your git repo, you can modify this step as appropriate.

```bash
pipx install tap-netsuite-rest
```

## Configuration

### Accepted Config Options

Every config key the tap reads is declared, with a description, in `config_jsonschema` in `tap_netsuite_rest/tap.py`.
Only `window_days` (10) and `remove_unauthorized_streams` (true) have schema defaults; other "code fallback" values are applied where the key is read.
Truthiness flags accept booleans or strings, and any non-empty string (including `"false"`) is truthy.

A full list of supported settings and capabilities for this
tap is available by running:

```bash
tap-netsuite-rest --about
```

### Source Authentication and Authorization

- [ ] `Developer TODO:` If your tap requires special access on the source system, or any special authentication requirements, provide those here.

## Usage

You can easily run `tap-netsuite-rest` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Tap Directly

```bash
tap-netsuite-rest --version
tap-netsuite-rest --help
tap-netsuite-rest --config CONFIG --discover > ./catalog.json
```

## Developer Resources

- [ ] `Developer TODO:` As a first step, scan the entire project for the text "`TODO:`" and complete any recommended steps, deleting the "TODO" references once completed.

### Initialize your Development Environment

```bash
pipx install poetry
poetry install
```

### Create and Run Tests

Create tests within the `tap_netsuite_rest/tests` subfolder and
  then run:

```bash
poetry run pytest
```

You can also test the `tap-netsuite-rest` CLI interface directly using `poetry run`:

```bash
poetry run tap-netsuite-rest --help
```

### Testing with [Meltano](https://www.meltano.com)

_**Note:** This tap will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

Your project comes with a custom `meltano.yml` project file already created. Open the `meltano.yml` and follow any _"TODO"_ items listed in
the file.

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd tap-netsuite-rest
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke tap-netsuite-rest --version
# OR run a test `elt` pipeline:
meltano elt tap-netsuite-rest target-jsonl
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the SDK to 
develop your own taps and targets.
