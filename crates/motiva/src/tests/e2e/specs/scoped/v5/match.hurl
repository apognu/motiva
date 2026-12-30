# Do not match concatenated name on the scoped index

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&limit=100&index_type=scoped
{
    "queries": {
        "test": {
            "schema": "Person",
            "properties": {
                "name": [
                    "Vladimirvladimirovichputin"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[?(@.id == 'Q7747')]" not exists
