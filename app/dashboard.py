
"""Minimal NIDH reporting dashboard using PostgreSQL CQRS projections."""

from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse

from .read_db import connect


router = APIRouter()


@router.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>NIDH Dashboard</title>
        <style>
            body {
                font-family: Arial, sans-serif;
                background: #f4f7fb;
                margin: 0;
                padding: 30px;
                color: #172b4d;
            }
            h1 { margin-bottom: 5px; }
            .subtitle { color: #607086; }
            .cards {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
                gap: 16px;
                margin: 25px 0;
            }
            .card, .panel {
                background: white;
                padding: 20px;
                border-radius: 12px;
                box-shadow: 0 2px 8px #00000010;
            }
            .value {
                font-size: 32px;
                font-weight: bold;
                color: #1769aa;
            }
            table {
                width: 100%;
                border-collapse: collapse;
                margin-top: 12px;
            }
            th, td {
                padding: 12px;
                border-bottom: 1px solid #e5eaf0;
                text-align: left;
            }
            th { background: #eef3f8; }
            .panel { margin-bottom: 20px; overflow-x: auto; }
            .error { color: #b42318; }
        </style>
    </head>
    <body>
        <h1>National Immunisation Data Hub</h1>
        <p class="subtitle">Synthetic vaccination reporting dashboard</p>

        <div class="cards">
            <div class="card">
                <p>Total vaccinations</p>
                <div class="value" id="total">--</div>
            </div>
            <div class="card">
                <p>Reporting districts</p>
                <div class="value" id="districts">--</div>
            </div>
            <div class="card">
                <p>Reporting facilities</p>
                <div class="value" id="facilities">--</div>
            </div>
        </div>

        <div class="panel">
            <h2>Vaccinations by district and vaccine</h2>
            <table>
                <thead>
                    <tr>
                        <th>District</th>
                        <th>Vaccine</th>
                        <th>Count</th>
                    </tr>
                </thead>
                <tbody id="summary"></tbody>
            </table>
        </div>

        <div class="panel">
            <h2>Projection information</h2>
            <p id="updated">Loading...</p>
            <p>Source: PostgreSQL CQRS read projection</p>
            <p id="error" class="error"></p>
        </div>

        <script>
            async function loadDashboard() {
                try {
                    const response = await fetch("/dashboard/data");
                    if (!response.ok) throw new Error("Dashboard data unavailable");

                    const data = await response.json();

                    document.getElementById("total").textContent =
                        data.total_vaccinations;
                    document.getElementById("districts").textContent =
                        data.reporting_districts;
                    document.getElementById("facilities").textContent =
                        data.reporting_facilities;

                    const tbody = document.getElementById("summary");
                    tbody.replaceChildren();

                    for (const row of data.summaries) {
                        const tr = document.createElement("tr");
                        for (const value of [
                            row.district_id,
                            row.vaccine_code,
                            row.vaccination_count
                        ]) {
                            const td = document.createElement("td");
                            td.textContent = value;
                            tr.appendChild(td);
                        }
                        tbody.appendChild(tr);
                    }

                    document.getElementById("updated").textContent =
                        "Last projection: " +
                        (data.last_projection || "Not available");

                    document.getElementById("error").textContent = "";
                } catch (error) {
                    document.getElementById("error").textContent =
                        error.message;
                }
            }

            loadDashboard();
            setInterval(loadDashboard, 10000);
        </script>
    </body>
    </html>
    """


@router.get("/dashboard/data")
def dashboard_data():
    try:
        with connect() as db:
            with db.cursor() as cur:
                cur.execute("""
                    SELECT district_id, vaccine_code, vaccination_count
                    FROM district_vaccine_summary
                    ORDER BY district_id, vaccine_code
                """)
                summaries = [
                    {
                        "district_id": district,
                        "vaccine_code": vaccine,
                        "vaccination_count": count
                    }
                    for district, vaccine, count in cur.fetchall()
                ]

                cur.execute("""
                    SELECT COUNT(DISTINCT facility_id)
                    FROM facility_vaccine_summary
                """)
                facilities = cur.fetchone()[0]

                cur.execute("""
                    SELECT last_success_at
                    FROM projector_state
                    WHERE singleton_id = 1
                """)
                result = cur.fetchone()

        return {
            "total_vaccinations": sum(
                row["vaccination_count"] for row in summaries
            ),
            "reporting_districts": len({
                row["district_id"] for row in summaries
            }),
            "reporting_facilities": facilities,
            "summaries": summaries,
            "last_projection": (
                result[0].isoformat() if result else None
            )
        }

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="Dashboard reporting data unavailable"
        ) from exc


@router.get("/dashboard/facilities/{facility_id}")
def facility_dashboard_data(facility_id: str):
    """Retrieve vaccination summaries for one facility.

    Uses the PostgreSQL CQRS read projection.
    Does not modify vaccination or projection records.
    """
    try:
        with connect() as db:
            with db.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        district_id,
                        vaccine_code,
                        vaccination_count,
                        updated_at
                    FROM facility_vaccine_summary
                    WHERE facility_id = %s
                    ORDER BY vaccine_code
                    """,
                    (facility_id,),
                )

                rows = cur.fetchall()

        if not rows:
            raise HTTPException(
                status_code=404,
                detail="No vaccination summary for this facility",
            )

        return {
            "facility_id": facility_id,
            "district_id": rows[0][0],
            "total_vaccinations": sum(
                int(row[2]) for row in rows
            ),
            "vaccines": [
                {
                    "vaccine_code": row[1],
                    "vaccination_count": int(row[2]),
                    "updated_at": (
                        row[3].isoformat()
                        if row[3] is not None
                        else None
                    ),
                }
                for row in rows
            ],
            "read_path": "PostgreSQL CQRS projection",
        }

    except HTTPException:
        raise

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="Facility reporting data unavailable",
        ) from exc
