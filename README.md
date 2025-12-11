## Getting Started
```sh
go run ./client --csv=data/testcases.csv
```

## Bonus Implemented
1. Multiple consistency levels: Linearizable (default), Eventual, ALL (Inspired from Cassandra).
2. Configurable clusters.

## References
1. https://go.dev/doc/
2. https://github.com/grpc/grpc-go/tree/master/examples/helloworld/
3. https://protobuf.dev/reference/go/go-generated/#package
4. https://gobyexample.com/
5. https://github.com/redis/go-redis
6. https://www.alexedwards.net/blog/an-introduction-to-packages-imports-and-modules
7. https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels#consistency-levels-and-throughput
8. https://docs.datastax.com/en/cassandra-oss/3.0/cassandra/dml/dmlConfigConsistency.html
9. **[LLM Usage]** Used Google Gemini for:
    - Go syntax reference, generating snippets for utility functions like marshal & unmarshal data, redis helper functions. These snippets were used to understand the capabilities of the API's in a sample scratch file.
    - Creating the regex used to parse the input file with set, nodes & transactions.
    - Brainstorming about various possible scenarios in the prepare, accept & commit phases along with 2PC properties.
    - Exchanging ideas on how to organise (directory, file structure separation) the code.
    - Getting suggestions on which library to use for hypergraph partitioning.

## Author
**Name:** Vignesh Ramachandran

**SBU ID:** 116522856
