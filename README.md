> [!WARNING]
> **UNOFFICIAL, UNSTABLE PROTOTYPE — NOT FOR PRODUCTION USE.**
> This branch (`irsa-tap-native`) is a personal experiment by an individual developer. It is
> **not** an official release, product, or service of the hats-tap / LSDB / astronomy-commons
> projects, IPAC, IRSA, Caltech, NASA, or the SPHEREx mission, and is not endorsed or supported by
> any of them. It may change or disappear at any time, may contain bugs that return incorrect
> results, and has had no security review. Host names, paths and URLs mentioned here refer to a
> private development setup and are not public services.
> For the real project see https://github.com/astronomy-commons/hats-tap.


# hats-tap

[![Template](https://img.shields.io/badge/Template-LINCC%20Frameworks%20Python%20Project%20Template-brightgreen)](https://lincc-ppt.readthedocs.io/en/latest/)

[![PyPI](https://img.shields.io/pypi/v/hats-tap?color=blue&logo=pypi&logoColor=white)](https://pypi.org/project/hats-tap/)
[![GitHub Workflow Status](https://img.shields.io/github/actions/workflow/status/astronomy-commons/hats-tap/smoke-test.yml)](https://github.com/astronomy-commons/hats-tap/actions/workflows/smoke-test.yml)
[![Codecov](https://codecov.io/gh/astronomy-commons/hats-tap/branch/main/graph/badge.svg)](https://codecov.io/gh/astronomy-commons/hats-tap)
[![Read The Docs](https://img.shields.io/readthedocs/hats-tap)](https://hats-tap.readthedocs.io/)
[![Benchmarks](https://img.shields.io/github/actions/workflow/status/astronomy-commons/hats-tap/asv-main.yml?label=benchmarks)](https://astronomy-commons.github.io/hats-tap/)

This project was automatically generated using the LINCC-Frameworks 
[python-project-template](https://github.com/lincc-frameworks/python-project-template).

A repository badge was added to show that this project uses the python-project-template, however it's up to
you whether or not you'd like to display it!

For more information about the project template see the 
[documentation](https://lincc-ppt.readthedocs.io/en/latest/).

## Dev Guide - Getting Started

Before installing any dependencies or writing code, it's a great idea to create a
virtual environment. LINCC-Frameworks engineers primarily use `conda` to manage virtual
environments. If you have conda installed locally, you can run the following to
create and activate a new environment.

```
>> conda create -n <env_name> python=3.11
>> conda activate <env_name>
```

Once you have created a new environment, you can install this project for local
development using the following commands:

```
>> ./.setup_dev.sh
>> conda install pandoc
```

Notes:
1. `./.setup_dev.sh` will initialize pre-commit for this local repository, so
   that a set of tests will be run prior to completing a local commit. For more
   information, see the Python Project Template documentation on 
   [pre-commit](https://lincc-ppt.readthedocs.io/en/latest/practices/precommit.html)
2. Install `pandoc` allows you to verify that automatic rendering of Jupyter notebooks
   into documentation for ReadTheDocs works as expected. For more information, see
   the Python Project Template documentation on
   [Sphinx and Python Notebooks](https://lincc-ppt.readthedocs.io/en/latest/practices/sphinx.html#python-notebooks)

## Running the TAP server with gunicorn

Install the optional server extra (or install `gunicorn` separately), then run gunicorn
against the provided WSGI callable:

```
pip install 'hats-tap[server]'
gunicorn "hats_tap.tap_server:application" --bind 0.0.0.0:43213
```
