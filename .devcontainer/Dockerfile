FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm

# The base image ships a Yarn apt source whose signing key is no longer valid.
# That makes every later `apt-get update` fail, and with it the installation of
# the dev container features (Docker, Java, ...). Yarn is not used here.
RUN rm -f /etc/apt/sources.list.d/yarn.list
