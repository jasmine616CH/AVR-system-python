async def test_invalid_query_returns_common_validation_error(client):
    response = await client.get(
        "/api/v1/health?verbose=not-a-bool",
        headers={"X-Service-Key": "test-service-secret"},
    )

    assert response.status_code == 422
    assert response.headers["X-Trace-Id"] == response.json()["trace_id"]
    assert response.json()["code"] == 422
    assert response.json()["message"] == "Request validation failed"
    assert response.json()["data"]


async def test_invalid_trace_id_is_replaced(client):
    response = await client.get("/health/live", headers={"X-Trace-Id": "invalid trace id"})

    assert response.status_code == 200
    assert response.headers["X-Trace-Id"] != "invalid trace id"
    assert response.headers["X-Trace-Id"] == response.json()["trace_id"]
