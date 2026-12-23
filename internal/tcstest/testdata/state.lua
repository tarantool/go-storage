-- Returns whether the config storage works on the instance and is replicated from
-- the given number of the instances, itself included, and whether it takes writes.
local expected = ...

if box.info.status ~= 'running' or config == nil or config.storage == nil or
        config.storage.info.status ~= 'connected' or
        box.space.config_storage == nil or
        box.space.config_storage.index.deadline == nil then
    return false, false
end

local count = 0
for _, replica in pairs(box.info.replication) do
    local follows = replica.upstream ~= nil and replica.upstream.status == 'follow'
    if follows or replica.id == box.info.id then
        count = count + 1
    end
end

return count >= expected, not box.info.ro
