-- init.lua
box.cfg{
    memtx_memory = 256 * 1024 * 1024 -- 256 МБ RAM
}

box.once('init_schema_v3', function()
    local messages = box.schema.space.create('messages', { if_not_exists = true })
    
    messages:format({
        { name = 'id',          type = 'unsigned' }, 
        { name = 'bucket_id',   type = 'unsigned' }, 
        { name = 'dialog_id',   type = 'string'   }, 
        { name = 'sender_id',   type = 'string'   }, 
        { name = 'receiver_id', type = 'string'   }, 
        { name = 'text',        type = 'string'   }, 
        { name = 'created_at',  type = 'unsigned' }  
    })

    messages:create_index('primary', {
        type = 'TREE',
        parts = { 'id' },
        if_not_exists = true
    })

    messages:create_index('bucket_dialog_time', {
        type = 'TREE',
        parts = { 
            { field = 'bucket_id',   type = 'unsigned' }, 
            { field = 'dialog_id',   type = 'string' }, 
            { field = 'id',          type = 'unsigned', sort_order = 'desc' } 
        },
        if_not_exists = true
    })
    
    box.schema.user.create('net_user', { password = 'net_password', if_not_exists = true })
    box.schema.user.grant('net_user', 'read,write,execute', 'universe', nil, { if_not_exists = true })
end)

-- ХРАНИМАЯ ПРОЦЕДУРА ДЛЯ БЕЗОПАСНОГО ЧТЕНИЯ ДАННЫХ ИЗ .NET
function get_dialog_list(bucket_id, dialog_id, limit, before_id)
    local result = {}
    local count = 0
    
    -- Преобразуем входящие строки параметров в числа
    local b_id = tonumber(bucket_id)
    local lim = tonumber(limit)
    local start_id = before_id and tonumber64(before_id) or 18446744073709551615ULL
    
    local index = box.space.messages.index.bucket_dialog_time
    -- Используем классический LE итератор
    for _, tuple in index:pairs({b_id, dialog_id, start_id}, {iterator = 'LE'}) do
        
        if tuple.bucket_id ~= b_id or tuple.dialog_id ~= dialog_id then
            break
        end
        
        if tuple.id ~= start_id then
            -- Возвращаем СТРОГИЙ массив строк, он гарантирует 0% зависаний в C#!
            table.insert(result, {
                tostring(tuple.id),
                tostring(tuple.sender_id),
                tostring(tuple.receiver_id),
                tostring(tuple.text),
                tostring(tuple.created_at)
            })
            count = count + 1
            if count >= lim then break end
        end
    end
    
    return result
end
