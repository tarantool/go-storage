-- Undoes cutoff.lua.
local replication = rawget(_G, 'tcstest_replication')

if replication ~= nil then
    rawset(_G, 'tcstest_replication', nil)
    box.cfg({replication = replication})
end
