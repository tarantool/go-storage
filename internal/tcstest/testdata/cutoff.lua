-- Stops the replication from the instances with the given addresses.
local addresses = ...

rawset(_G, 'tcstest_replication', rawget(_G, 'tcstest_replication') or box.cfg.replication)

local rest = {}
for _, peer in pairs(box.cfg.replication) do
    local is_cut = false
    for _, address in pairs(addresses) do
        is_cut = is_cut or peer.uri == address
    end
    if not is_cut then
        table.insert(rest, peer)
    end
end

box.cfg({replication = rest})
