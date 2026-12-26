export const rights: Record<string, string> = {
  finance: "finance.view",
  orders: "orders.view",
  stock: "stock_transfer.view",
};
export function admin(u: any) {
  return [u.role, ...(u.roles || [])].some((r) =>
    ["owner", "admin"].includes(String(r?.roleCode || r).toLowerCase()),
  );
}
export function can(u: any, key: string, branch = u.activeBranchId) {
  if (admin(u)) return true;
  const p = u.branchPermissions?.find((x: any) => x.branchId === branch);
  if (!p || p.deniedPermissionKeys?.includes(key)) return false;
  return [...p.permissionKeys, ...p.extraPermissionKeys].some(
    (k) => k === key || k === "*",
  );
}
export function allowed(u: any, r: any) {
  if (!admin(u) && (!u.activeBranchId || !can(u, "menu.internal_chat")))
    return false;
  switch (r.kind) {
    case "dm":
    case "group":
      return r.members.includes(u.id);
    case "all":
    case "notice":
      return true;
    case "dept":
      return u.depts.includes(r.departmentId);
    case "branch":
    case "finance":
    case "orders":
    case "stock":
      return (
        u.branches.includes(r.branchId) &&
        (!rights[r.kind] || can(u, rights[r.kind], r.branchId))
      );
    default:
      return false;
  }
}
