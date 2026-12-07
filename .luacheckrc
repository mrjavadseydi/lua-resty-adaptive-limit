-- Luacheck configuration for lua-resty-adaptive-limit.
std = "luajit"
globals = { "ngx" }
max_line_length = false

files["spec/**/*.lua"] = {
    std = "luajit+busted",
    globals = { "ngx" },
}
