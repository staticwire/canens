# The BuildKit image of the docker-container builder that publishes the image;
# no job builds this file. Dependabot updates the tag and the digest.
FROM moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c AS buildkit
