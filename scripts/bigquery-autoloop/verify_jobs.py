"""Check the query and named-job lifecycle against the running local REST API."""

import json
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def request(url, payload=None, expected=200):
    body = None if payload is None else json.dumps(payload).encode()
    req = Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer devcloud-test-token",
        },
    )
    try:
        response = urlopen(req, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        if response.status != expected:
            raise RuntimeError(
                f"{req.get_method()} {url} returned {response.status}, expected {expected}"
            )
        return json.load(response)


def check_rows(page, job_id):
    assert page["jobReference"]["jobId"] == job_id and page["jobComplete"]
    assert page["totalRows"] == "2"
    rows = [[cell["v"] for cell in row["f"]] for row in page["rows"]]
    assert rows == [["1", "37"], ["2", "31"]], "unexpected query result"


def main(endpoint, project, dataset, table, location):
    root = f"{endpoint}/bigquery/v2/projects/{project}"
    sql = f"SELECT id, age FROM `{project}.{dataset}.{table}` WHERE age >= 30 ORDER BY id"
    query = {"query": sql, "useLegacySql": False}
    first = request(f"{root}/queries", {**query, "location": location})
    job_id = first["jobReference"]["jobId"]
    assert job_id, "jobs.query returned an empty job ID"
    check_rows(first, job_id)
    check_rows(request(f"{root}/queries/{job_id}"), job_id)

    job_id = "verify_retry"
    payload = {
        "jobReference": {"jobId": job_id, "location": location},
        "configuration": {"query": query},
    }
    accepted = request(f"{root}/jobs", payload)
    assert accepted["jobReference"]["jobId"] == job_id
    assert accepted["status"]["state"] == "DONE" and "errorResult" not in accepted["status"]
    retry = request(f"{root}/jobs", payload, expected=409)
    assert retry["error"]["errors"][0]["reason"] == "duplicate"
    assert request(f"{root}/jobs/{job_id}") == accepted
    check_rows(request(f"{root}/queries/{job_id}"), job_id)


if __name__ == "__main__":
    main(*sys.argv[1:])
