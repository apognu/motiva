# Match misspelled name on the scoped index

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&index_type=scoped
{
    "queries": {
        "test": {
            "schema": "Person",
            "properties": {
                "name": [
                    "Vladimr Vladimirovch Puttin"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[?(@.id == 'Q7747')].caption" contains "Vladimir Vladimirovich PUTIN"

# Match address on the scoped index

POST http://{{baseUrl}}/match/eu_fsf?threshold=0.0&cutoff=0.0&index_type=scoped
{
    "queries": {
        "test": {
            "schema": "Organization",
            "properties": {
                "address": [
                    "Maltseva street 54, 160009 Vologda, Russia"
                ]
            }
        }
    }
}

HTTP 200

[Asserts]
jsonpath "$.responses.test.status" == 200
jsonpath "$.responses.test.results[*].id" contains "NK-2CUomiD2azL8hqw8gituB4"
