# Do not match concatenated name

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&limit=100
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

# Do not match misspelled name part next to an unknown one

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&limit=100
{
    "queries": {
        "test": {
            "schema": "Person",
            "properties": {
                "name": [
                    "Putkin Qwxzyvb"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[?(@.id == 'Q7747')]" not exists

# Do not match misspelled address

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&limit=100
{
    "queries": {
        "test": {
            "schema": "Organization",
            "properties": {
                "address": [
                    "Maltsevva Volgoda"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[?(@.id == 'NK-2CUomiD2azL8hqw8gituB4')]" not exists

# Match phonetically similar name

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&limit=100
{
    "queries": {
        "test": {
            "schema": "Person",
            "properties": {
                "name": [
                    "Puutteen"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[?(@.id == 'Q7747')]" exists
