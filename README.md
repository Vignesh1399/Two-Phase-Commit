## Getting Started
```sh
./start.sh
```
## References
1. https://go.dev/doc/
2. https://github.com/grpc/grpc-go/tree/master/examples/helloworld/
3. https://protobuf.dev/reference/go/go-generated/#package
4. https://gobyexample.com/
5. https://github.com/redis/go-redis
6. https://www.alexedwards.net/blog/an-introduction-to-packages-imports-and-modules
7. **[LLM Usage]** Used Google Gemini for:
    - Go syntax reference, generating snippets for utility functions like marshal & unmarshal data, redis helper functions. These snippets were used to understand the capabilities of the API's in a sample scratch file.
    - Creating the regex used to parse the input file with set, nodes & transactions.
    - Brainstorming about various possible scenarios in the prepare, accept & commit phases.
    - Exchanging ideas on how to organise (directory, file structure separation) the code.

## Author
**Name:** Vignesh Ramachandran

**SBU ID:** 116522856

## TODO
- print db WAL
- DB Migration for printdb after resharding
- cleanup code, resharding prompts
- Consistency, linearizability, read from leader, strict  - consensus
- redis clear / flushall, instead of docker compose up & down
- check idempotency key
