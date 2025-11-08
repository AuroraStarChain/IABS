const API_URL = "https://{API_GATEWAY_ID}.execute-api.{REGION}.amazonaws.com/Prod/regras";

export async function createRule(data) {
  const res = await fetch(API_URL, {
    method: "POST",
    body: JSON.stringify({ action: "create_rule", ...data }),
  });
  return res.json();
}

export async function listRules() {
  const res = await fetch(API_URL, {
    method: "POST",
    body: JSON.stringify({ action: "list_rules" }),
  });
  return res.json();
}

export async function applyRule(data) {
  const res = await fetch(API_URL, {
    method: "POST",
    body: JSON.stringify({ action: "apply", ...data }),
  });
  return res.json();
}
export async function deleteRule(data) {
  const res = await fetch(API_URL, {
    method: "POST",
    body: JSON.stringify({ action: "delete_rule", ...data }),
  });
  return res.json();
}       