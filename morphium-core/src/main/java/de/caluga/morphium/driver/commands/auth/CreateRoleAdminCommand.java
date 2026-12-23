package de.caluga.morphium.driver.commands.auth;

import de.caluga.morphium.driver.commands.AdminMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class CreateRoleAdminCommand extends AdminMongoCommand<CreateRoleAdminCommand> {
    private String roleName;
    private List<Privilege> privileges;
    private List<Map<String, String>> roles;

    public CreateRoleAdminCommand(MongoConnection d) {
        super(d);
    }

    @Override
    public String getCommandName() {
        return "createRole";
    }

    @Override
    public Map<String, Object> asMap() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("createRole", roleName != null ? roleName : getColl());
        if (privileges != null) {
            List<Object> list = new ArrayList<>();
            for (Privilege p : privileges) {
                Map<String, Object> pm = new LinkedHashMap<>();
                pm.put("actions", p.getActions());
                if (p.getResource() != null) {
                    Resource res = p.getResource();
                    Map<String, Object> rm = new LinkedHashMap<>();
                    if (res.getDb() != null) {
                        rm.put("db", res.getDb());
                    }
                    if (res.getCollection() != null) {
                        rm.put("collection", res.getCollection());
                    }
                    if (res.getCluster() != null) {
                        rm.put("cluster", res.getCluster());
                    }
                    if (res.getAnyResource() != null) {
                        rm.put("anyResource", res.getAnyResource());
                    }
                    pm.put("resource", rm);
                }
                list.add(pm);
            }
            map.put("privileges", list);
        }
        if (roles != null) {
            map.put("roles", roles);
        }
        map.put("$db", getDb() != null ? getDb() : "admin");
        return map;
    }

    public String getRoleName() {
        return roleName;
    }

    public CreateRoleAdminCommand setRoleName(String roleName) {
        this.roleName = roleName;
        return this;
    }

    public List<Privilege> getPrivileges() {
        return privileges;
    }

    public CreateRoleAdminCommand setPrivileges(List<Privilege> privileges) {
        this.privileges = privileges;
        return this;
    }

    public List<Map<String, String>> getRoles() {
        return roles;
    }

    public CreateRoleAdminCommand setRoles(List<Map<String, String>> roles) {
        this.roles = roles;
        return this;
    }

    public static class Privilege {
        private List<String> actions;
        private Resource resource;

        public List<String> getActions() {
            return actions;
        }

        public Privilege setActions(List<String> actions) {
            this.actions = actions;
            return this;
        }

        public Resource getResource() {
            return resource;
        }

        public Privilege setResource(Resource resource) {
            this.resource = resource;
            return this;
        }
    }

    public static class Resource {
        private String db;
        private String collection;
        private Boolean cluster;
        private Boolean anyResource;

        public String getDb() {
            return db;
        }

        public Resource setDb(String db) {
            this.db = db;
            return this;
        }

        public String getCollection() {
            return collection;
        }

        public Resource setCollection(String collection) {
            this.collection = collection;
            return this;
        }

        public Boolean getCluster() {
            return cluster;
        }

        public Resource setCluster(Boolean cluster) {
            this.cluster = cluster;
            return this;
        }

        public Boolean getAnyResource() {
            return anyResource;
        }

        public Resource setAnyResource(Boolean anyResource) {
            this.anyResource = anyResource;
            return this;
        }
    }
}
