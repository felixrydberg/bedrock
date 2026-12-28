@rem bedrock-cli against the running local stack, with the current folder as its working directory.
@docker run --rm -i --init --network container:bedrock-local-bedrock-1 --volumes-from bedrock-local-bedrock-1 -v "%CD%:/work" -w /work --entrypoint bedrock-cli bedrock-local %*
