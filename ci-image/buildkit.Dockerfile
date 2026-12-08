# The BuildKit image of the docker-container builder that publishes the image;
# no job builds this file. Dependabot updates the tag and the digest.
FROM moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c AS buildkit
