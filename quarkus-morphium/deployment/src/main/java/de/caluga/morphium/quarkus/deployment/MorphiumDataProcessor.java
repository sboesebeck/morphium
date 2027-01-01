package de.caluga.morphium.quarkus.deployment;

import de.caluga.morphium.data.AbstractMorphiumRepository;
import de.caluga.morphium.data.AtomicUpdateSpec;
import de.caluga.morphium.data.DerivedUpdate;
import de.caluga.morphium.data.FindMethodBridge;
import de.caluga.morphium.data.JdqlDelete;
import de.caluga.morphium.data.JdqlMethodBridge;
import de.caluga.morphium.data.LifecycleBridge;
import de.caluga.morphium.data.JdqlOperands;
import de.caluga.morphium.data.JdqlOrdinalParameters;
import de.caluga.morphium.data.JdqlParser;
import de.caluga.morphium.data.JdqlUpdate;
import de.caluga.morphium.data.UnsupportedParameterStyles;
import de.caluga.morphium.data.MethodNameParser;
import de.caluga.morphium.data.QueryDescriptor;
import de.caluga.morphium.data.QueryMethodBridge;
import de.caluga.morphium.data.RepositoryMetadata;
import de.caluga.morphium.data.ResultShapes;
import de.caluga.morphium.quarkus.data.QuarkusMorphiumRepository;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.GeneratedBeanBuildItem;
import io.quarkus.arc.deployment.GeneratedBeanGizmoAdaptor;
import io.quarkus.deployment.GeneratedClassGizmoAdaptor;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.GeneratedClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.gizmo.ClassCreator;
import io.quarkus.gizmo.ClassOutput;
import io.quarkus.gizmo.FieldCreator;
import io.quarkus.gizmo.FieldDescriptor;
import io.quarkus.gizmo.MethodCreator;
import io.quarkus.gizmo.MethodDescriptor;
import io.quarkus.gizmo.ResultHandle;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationTarget;
import org.jboss.jandex.AnnotationValue;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.FieldInfo;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.MethodInfo;
import org.jboss.jandex.MethodParameterInfo;
import org.jboss.jandex.ParameterizedType;
import org.jboss.jandex.PrimitiveType;
import org.jboss.jandex.Type;
import org.jboss.jandex.TypeVariable;
import org.jboss.logging.Logger;

import java.lang.reflect.Modifier;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

/**
 * Build-time processor for Jakarta Data {@code @Repository} interfaces.
 * <p>
 * Discovers repository interfaces via Jandex, validates them, and generates
 * implementation classes via Gizmo that extend {@link AbstractMorphiumRepository}
 * and delegate to its {@code doXxx()} methods.
 */
public class MorphiumDataProcessor {

    private static final Logger log = Logger.getLogger(MorphiumDataProcessor.class);

    private static final DotName REPOSITORY_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Repository");
    private static final DotName DATA_REPOSITORY = DotName.createSimple(
            "jakarta.data.repository.DataRepository");
    private static final DotName BASIC_REPOSITORY = DotName.createSimple(
            "jakarta.data.repository.BasicRepository");
    private static final DotName CRUD_REPOSITORY = DotName.createSimple(
            "jakarta.data.repository.CrudRepository");
    private static final DotName MORPHIUM_REPOSITORY = DotName.createSimple(
            "de.caluga.morphium.data.MorphiumRepository");
    private static final DotName ENTITY_ANNOTATION = DotName.createSimple(
            "de.caluga.morphium.annotations.Entity");
    private static final DotName ID_ANNOTATION = DotName.createSimple(
            "de.caluga.morphium.annotations.Id");

    // Jakarta Data lifecycle/query annotations
    private static final DotName FIND_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Find");
    private static final DotName BY_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.By");
    private static final DotName ORDER_BY_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.OrderBy");
    private static final DotName ORDER_BY_LIST_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.OrderBy$List");
    private static final DotName DELETE_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Delete");
    private static final DotName INSERT_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Insert");
    private static final DotName SAVE_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Save");
    private static final DotName UPDATE_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Update");
    private static final DotName ATOMIC_UPDATE_ANNOTATION = DotName.createSimple("de.caluga.morphium.data.AtomicUpdate");
    private static final DotName QUERY_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Query");
    private static final DotName PARAM_ANNOTATION = DotName.createSimple(
            "jakarta.data.repository.Param");

    // Special parameter types
    private static final DotName SORT_TYPE = DotName.createSimple("jakarta.data.Sort");
    private static final DotName ORDER_TYPE = DotName.createSimple("jakarta.data.Order");
    private static final DotName PAGE_REQUEST_TYPE = DotName.createSimple("jakarta.data.page.PageRequest");
    private static final DotName LIMIT_TYPE = DotName.createSimple("jakarta.data.Limit");
    private static final DotName PAGE_TYPE = DotName.createSimple("jakarta.data.page.Page");
    private static final DotName CURSORED_PAGE_TYPE = DotName.createSimple("jakarta.data.page.CursoredPage");
    private static final DotName COMPLETION_STAGE_TYPE = DotName.createSimple("java.util.concurrent.CompletionStage");

    // Metamodel types
    private static final String STATIC_METAMODEL_ANN = "jakarta.data.metamodel.StaticMetamodel";
    private static final String ATTRIBUTE_CLASS = "jakarta.data.metamodel.Attribute";
    private static final String SORTABLE_ATTRIBUTE_CLASS = "jakarta.data.metamodel.SortableAttribute";
    private static final String TEXT_ATTRIBUTE_CLASS = "jakarta.data.metamodel.TextAttribute";
    private static final String ATTRIBUTE_RECORD_CLASS = "jakarta.data.metamodel.impl.AttributeRecord";
    private static final String SORTABLE_ATTRIBUTE_RECORD_CLASS = "jakarta.data.metamodel.impl.SortableAttributeRecord";
    private static final String TEXT_ATTRIBUTE_RECORD_CLASS = "jakarta.data.metamodel.impl.TextAttributeRecord";

    // Morphium @Transient and @Property annotations
    private static final DotName TRANSIENT_ANNOTATION = DotName.createSimple(
            "de.caluga.morphium.annotations.Transient");
    private static final DotName PROPERTY_ANNOTATION = DotName.createSimple(
            "de.caluga.morphium.annotations.Property");

    // Common types for metamodel classification
    private static final Set<String> SORTABLE_TYPES = Set.of(
            "byte", "short", "int", "long", "float", "double", "char", "boolean",
            "java.lang.Byte", "java.lang.Short", "java.lang.Integer", "java.lang.Long",
            "java.lang.Float", "java.lang.Double", "java.lang.Character", "java.lang.Boolean",
            "java.math.BigDecimal", "java.math.BigInteger",
            "java.time.LocalDate", "java.time.LocalDateTime", "java.time.LocalTime",
            "java.time.Instant", "java.time.ZonedDateTime", "java.time.OffsetDateTime",
            "java.util.Date");

    // Standard CRUD/Basic method names that are handled by delegation
    private static final Set<String> CRUD_METHODS = Set.of(
            "findById", "findAll", "save", "saveAll", "delete", "deleteById", "deleteAll",
            "insert", "insertAll", "update", "updateAll",
            "distinct", "morphium", "query");

    // -----------------------------------------------------------------
    // Step 1: Discover @Repository interfaces
    // -----------------------------------------------------------------

    @BuildStep
    void discoverRepositories(CombinedIndexBuildItem combinedIndex,
                              BuildProducer<RepositoryBuildItem> repositoryProducer) {
        IndexView index = combinedIndex.getIndex();

        for (AnnotationInstance ann : index.getAnnotations(REPOSITORY_ANNOTATION)) {
            if (ann.target().kind() != AnnotationTarget.Kind.CLASS) continue;

            ClassInfo repoClass = ann.target().asClass();
            if (!repoClass.isInterface()) {
                log.warnf("@Repository on non-interface %s — skipping", repoClass.name());
                continue;
            }

            // Find the DataRepository/BasicRepository/CrudRepository superinterface and extract T, K
            TypeParameters tp = resolveEntityAndIdTypes(repoClass, index);
            if (tp == null) {
                // a repository that extends nothing (MOR-077): the entity of its lifecycle methods, or the first entity that it works on
                tp = resolveFromMethods(repoClass, index);
            }
            if (tp == null) {
                log.warnf("@Repository %s does not extend DataRepository/BasicRepository/CrudRepository and has no method that names an entity — skipping",
                        repoClass.name());
                continue;
            }

            // Find @Id field on entity class
            ClassInfo entityClassInfo = index.getClassByName(tp.entityType);
            if (entityClassInfo == null) {
                throw new IllegalStateException(
                        "@Repository " + repoClass.name() + " references entity " + tp.entityType
                        + " which is not in the Jandex index. Ensure it is annotated with @Entity.");
            }

            String idFieldName = findIdField(entityClassInfo, index);
            if (idFieldName == null) {
                throw new IllegalStateException(
                        "Entity " + tp.entityType + " referenced by @Repository " + repoClass.name()
                        + " has no @Id field.");
            }

            log.infof("Discovered @Repository %s → entity=%s, id=%s, idField=%s",
                    repoClass.name(), tp.entityType, tp.idType, idFieldName);

            repositoryProducer.produce(new RepositoryBuildItem(
                    repoClass.name().toString(),
                    tp.entityType.toString(),
                    tp.idType.toString(),
                    idFieldName));
        }
    }

    // -----------------------------------------------------------------
    // Step 2: Generate repository implementations via Gizmo
    // -----------------------------------------------------------------

    @BuildStep
    void generateRepositoryImpls(List<RepositoryBuildItem> repositories,
                                 CombinedIndexBuildItem combinedIndex,
                                 BuildProducer<GeneratedBeanBuildItem> generatedBeans,
                                 BuildProducer<ReflectiveClassBuildItem> reflectiveClasses,
                                 BuildProducer<AdditionalBeanBuildItem> additionalBeans) {
        if (repositories.isEmpty()) return;

        // Register QuarkusMorphiumRepository as a bean
        additionalBeans.produce(AdditionalBeanBuildItem.builder()
                .addBeanClass(QuarkusMorphiumRepository.class)
                .setUnremovable()
                .build());

        IndexView index = combinedIndex.getIndex();
        ClassOutput classOutput = new GeneratedBeanGizmoAdaptor(generatedBeans);

        for (RepositoryBuildItem repo : repositories) {
            generateImpl(repo, index, classOutput, reflectiveClasses);
        }
    }

    // -----------------------------------------------------------------
    // Step 3: Generate @StaticMetamodel classes
    // -----------------------------------------------------------------

    @BuildStep
    void generateStaticMetamodels(List<RepositoryBuildItem> repositories,
                                   CombinedIndexBuildItem combinedIndex,
                                   BuildProducer<GeneratedClassBuildItem> generatedClasses,
                                   BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        if (repositories.isEmpty()) return;

        IndexView index = combinedIndex.getIndex();
        ClassOutput classOutput = new GeneratedClassGizmoAdaptor(generatedClasses, true);

        // Collect unique entity classes
        Set<String> processedEntities = new LinkedHashSet<>();
        for (RepositoryBuildItem repo : repositories) {
            String entityClassName = repo.getEntityClassName();
            if (processedEntities.add(entityClassName)) {
                ClassInfo entityClass = index.getClassByName(DotName.createSimple(entityClassName));
                if (entityClass != null) {
                    generateMetamodel(entityClassName, entityClass, index, classOutput, reflectiveClasses);
                }
            }
        }
    }

    private void generateMetamodel(String entityClassName,
                                    ClassInfo entityClass,
                                    IndexView index,
                                    ClassOutput classOutput,
                                    BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        String metamodelClassName = entityClassName + "_";

        try (ClassCreator cc = ClassCreator.builder()
                .classOutput(classOutput)
                .className(metamodelClassName)
                .superClass(Object.class)
                .build()) {

            // Add @StaticMetamodel(EntityClass.class) annotation
            cc.addAnnotation(STATIC_METAMODEL_ANN)
                    .addValue("value", AnnotationValue.createClassValue("value",
                            Type.create(DotName.createSimple(entityClassName), Type.Kind.CLASS)));

            // Collect persistent fields from entity hierarchy
            List<MetamodelField> fields = collectMetamodelFields(entityClass, index);

            // Generate String constants (public static final String FIELD_NAME = "javaName")
            for (MetamodelField mf : fields) {
                FieldCreator fc = cc.getFieldCreator(mf.constantName, String.class);
                fc.setModifiers(Modifier.PUBLIC
                        | Modifier.STATIC
                        | Modifier.FINAL);
            }

            // Generate Attribute fields (public static final XxxAttribute<Entity> field)
            for (MetamodelField mf : fields) {
                String attributeType = mf.attributeInterfaceType();
                FieldCreator fc = cc.getFieldCreator(mf.javaName, attributeType);
                fc.setModifiers(Modifier.PUBLIC
                        | Modifier.STATIC
                        | Modifier.FINAL);
            }

            // Generate static initializer <clinit>
            try (MethodCreator clinit = cc.getMethodCreator("<clinit>", void.class)) {
                clinit.setModifiers(Modifier.STATIC);

                for (MetamodelField mf : fields) {
                    // Assign String constant: FIELD_NAME = "javaName"
                    ResultHandle nameValue = clinit.load(mf.javaName);
                    clinit.writeStaticField(
                            FieldDescriptor.of(metamodelClassName, mf.constantName, String.class),
                            nameValue);

                    // Create attribute record: new XxxAttributeRecord<>("javaName")
                    String recordClass = mf.attributeRecordType();
                    ResultHandle attrInstance = clinit.newInstance(
                            MethodDescriptor.ofConstructor(recordClass, String.class),
                            nameValue);

                    // Assign: field = new XxxAttributeRecord<>("javaName")
                    clinit.writeStaticField(
                            FieldDescriptor.of(metamodelClassName, mf.javaName, mf.attributeInterfaceType()),
                            attrInstance);
                }

                clinit.returnVoid();
            }

            log.infof("Generated @StaticMetamodel: %s", metamodelClassName);
        }

        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(metamodelClassName)
                .constructors(true).methods(true).fields(true).build());
    }

    private record MetamodelField(String javaName, String constantName, FieldCategory category) {

        String attributeInterfaceType() {
            return switch (category) {
                case TEXT -> TEXT_ATTRIBUTE_CLASS;
                case SORTABLE -> SORTABLE_ATTRIBUTE_CLASS;
                case BASIC -> ATTRIBUTE_CLASS;
            };
        }

        String attributeRecordType() {
            return switch (category) {
                case TEXT -> TEXT_ATTRIBUTE_RECORD_CLASS;
                case SORTABLE -> SORTABLE_ATTRIBUTE_RECORD_CLASS;
                case BASIC -> ATTRIBUTE_RECORD_CLASS;
            };
        }
    }

    private enum FieldCategory { TEXT, SORTABLE, BASIC }

    private List<MetamodelField> collectMetamodelFields(ClassInfo entityClass, IndexView index) {
        List<MetamodelField> result = new ArrayList<>();
        ClassInfo current = entityClass;

        while (current != null) {
            for (FieldInfo field : current.fields()) {
                // Skip static, transient, and @Transient fields
                if (Modifier.isStatic(field.flags())) continue;
                if (Modifier.isTransient(field.flags())) continue;
                if (field.hasAnnotation(TRANSIENT_ANNOTATION)) continue;

                String javaName = field.name();
                String constantName = toUpperSnakeCase(javaName);
                FieldCategory category = classifyField(field, index);

                result.add(new MetamodelField(javaName, constantName, category));
            }
            DotName superName = current.superName();
            if (superName == null || superName.toString().equals("java.lang.Object")) break;
            current = index.getClassByName(superName);
        }

        return result;
    }

    private FieldCategory classifyField(FieldInfo field, IndexView index) {
        String typeName = field.type().name().toString();

        if ("java.lang.String".equals(typeName) || "char".equals(typeName)
                || "java.lang.Character".equals(typeName)) {
            return FieldCategory.TEXT;
        }

        if (SORTABLE_TYPES.contains(typeName)) {
            return FieldCategory.SORTABLE;
        }

        // Check if it's an enum (enums are sortable)
        ClassInfo typeInfo = index.getClassByName(field.type().name());
        if (typeInfo != null && typeInfo.isEnum()) {
            return FieldCategory.SORTABLE;
        }

        return FieldCategory.BASIC;
    }

    private static String toUpperSnakeCase(String camelCase) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < camelCase.length(); i++) {
            char c = camelCase.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                sb.append('_');
            }
            sb.append(Character.toUpperCase(c));
        }
        return sb.toString();
    }

    // -----------------------------------------------------------------
    // Gizmo code generation
    // -----------------------------------------------------------------

    private void generateImpl(RepositoryBuildItem repo,
                              IndexView index,
                              ClassOutput classOutput,
                              BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {

        String implClassName = repo.getInterfaceName() + "_MorphiumImpl";
        String entityClassName = repo.getEntityClassName();
        String idClassName = repo.getIdClassName();
        String idFieldName = repo.getIdFieldName();

        // Determine which level of the repository hierarchy this implements
        ClassInfo repoInterface = index.getClassByName(DotName.createSimple(repo.getInterfaceName()));
        boolean isMorphium = implementsInterface(repoInterface, MORPHIUM_REPOSITORY, index);
        boolean isCrud = isMorphium || implementsInterface(repoInterface, CRUD_REPOSITORY, index);
        boolean isBasic = isCrud || implementsInterface(repoInterface, BASIC_REPOSITORY, index);

        String superClass = QuarkusMorphiumRepository.class.getName();
        String signature = buildGenericSignature(superClass, repo.getInterfaceName(),
                entityClassName, idClassName);

        try (ClassCreator cc = ClassCreator.builder()
                .classOutput(classOutput)
                .className(implClassName)
                .superClass(superClass)
                .interfaces(repo.getInterfaceName())
                .signature(signature)
                .build()) {

            cc.addAnnotation("jakarta.enterprise.context.ApplicationScoped");

            // Constructor: super(new RepositoryMetadata(Entity.class, Id.class, "idField"))
            generateConstructor(cc, entityClassName, idClassName, idFieldName);

            // BasicRepository methods
            if (isBasic) {
                generateFindById(cc);
                generateFindAll(cc);
                generateFindAllPaged(cc);
                // Check if repo declares findAll returning CursoredPage
                if (repoInterface != null && hasFindAllCursored(repoInterface)) {
                    generateFindAllCursored(cc);
                }
                generateSave(cc);
                generateSaveAll(cc);
                generateDelete(cc);
                generateDeleteById(cc);
                generateDeleteAll(cc);
                generateDeleteAllNoArg(cc);
            }

            // CrudRepository methods
            if (isCrud) {
                generateInsert(cc);
                generateInsertAll(cc);
                generateUpdate(cc);
                generateUpdateAll(cc);
            }

            // MorphiumRepository methods
            if (isMorphium) {
                generateDistinct(cc);
                generateMorphium(cc);
                generateQuery(cc);
            }

            // Custom query methods
            if (repoInterface != null) {
                Set<String> entityFields = collectEntityFields(
                        index.getClassByName(DotName.createSimple(entityClassName)), index);
                generateCustomQueryMethods(cc, repoInterface, index, entityClassName, entityFields, reflectiveClasses);
            }

            log.infof("Generated repository implementation: %s", implClassName);
        }

        // Register for reflection (native image)
        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(implClassName)
                .constructors(true).methods(true).fields(true).build());
    }

    // -- Constructor generation --

    private void generateConstructor(ClassCreator cc,
                                     String entityClassName,
                                     String idClassName,
                                     String idFieldName) {
        try (MethodCreator ctor = cc.getMethodCreator("<init>", void.class)) {
            ctor.setModifiers(Modifier.PUBLIC);

            ResultHandle entityClass = ctor.loadClassFromTCCL(entityClassName);
            ResultHandle idClass = ctor.loadClassFromTCCL(idClassName);
            ResultHandle idField = ctor.load(idFieldName);

            ResultHandle metadata = ctor.newInstance(
                    MethodDescriptor.ofConstructor(RepositoryMetadata.class,
                            Class.class, Class.class, String.class),
                    entityClass, idClass, idField);

            ctor.invokeSpecialMethod(
                    MethodDescriptor.ofMethod(QuarkusMorphiumRepository.class,
                            "<init>", void.class, RepositoryMetadata.class),
                    ctor.getThis(), metadata);

            ctor.returnVoid();
        }
    }

    // -- BasicRepository method generation --
    // Jakarta Data 1.0: findById returns Optional<T>, save returns <S extends T> S, etc.

    private void generateFindById(ClassCreator cc) {
        // Optional<T> findById(K id)
        try (MethodCreator mc = cc.getMethodCreator("findById", Optional.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doFindById", Optional.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateFindAll(ClassCreator cc) {
        // Stream<T> findAll()
        try (MethodCreator mc = cc.getMethodCreator("findAll", Stream.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doFindAll", Stream.class),
                    mc.getThis());
            mc.returnValue(result);
        }
    }

    private void generateFindAllPaged(ClassCreator cc) {
        // Page<T> findAll(PageRequest pageRequest, Order<T> sortBy)
        String pageClass = "jakarta.data.page.Page";
        String pageRequestClass = "jakarta.data.page.PageRequest";
        String orderClass = "jakarta.data.Order";
        try (MethodCreator mc = cc.getMethodCreator("findAll", pageClass,
                pageRequestClass, orderClass)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doFindAllPaged", "jakarta.data.page.Page",
                            "jakarta.data.page.PageRequest", "jakarta.data.Order"),
                    mc.getThis(), mc.getMethodParam(0), mc.getMethodParam(1));
            mc.returnValue(result);
        }
    }

    private boolean hasFindAllCursored(ClassInfo repoInterface) {
        for (MethodInfo method : repoInterface.methods()) {
            if ("findAll".equals(method.name())
                    && method.returnType().name().equals(CURSORED_PAGE_TYPE)) {
                return true;
            }
        }
        return false;
    }

    private void generateFindAllCursored(ClassCreator cc) {
        // CursoredPage<T> findAll(PageRequest pageRequest, Order<T> sortBy)
        String cursoredPageClass = "jakarta.data.page.CursoredPage";
        String pageRequestClass = "jakarta.data.page.PageRequest";
        String orderClass = "jakarta.data.Order";
        try (MethodCreator mc = cc.getMethodCreator("findAll", cursoredPageClass,
                pageRequestClass, orderClass)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doFindAllCursored", "jakarta.data.page.CursoredPage",
                            "jakarta.data.page.PageRequest", "jakarta.data.Order"),
                    mc.getThis(), mc.getMethodParam(0), mc.getMethodParam(1));
            mc.returnValue(result);
        }
    }

    private void warnIfMissingIdInOrderBy(MethodInfo method, String orderBySpec,
                                           String entityClassName, Set<String> entityFields) {
        // Check if "id" field is included in the orderBy spec
        Set<String> orderByFields = new HashSet<>();
        for (String part : orderBySpec.split(",")) {
            String[] fieldAndDir = part.split(":");
            orderByFields.add(fieldAndDir[0]);
        }
        if (!orderByFields.contains("id")) {
            log.warnf("CursoredPage method %s.%s has @OrderBy %s but does not include the @Id field 'id'. "
                            + "Without a unique tie-breaker, cursor-based pagination may produce duplicate or missing results. "
                            + "Consider adding @OrderBy(\"id\") as last sort criterion.",
                    method.declaringClass().name(), method.name(), orderByFields);
        }
    }

    private void generateSave(ClassCreator cc) {
        // <S extends T> S save(S entity)
        try (MethodCreator mc = cc.getMethodCreator("save", Object.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doSave", Object.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateSaveAll(ClassCreator cc) {
        // <S extends T> List<S> saveAll(List<S> entities)
        try (MethodCreator mc = cc.getMethodCreator("saveAll", List.class, List.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doSaveAll", List.class, List.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateDelete(ClassCreator cc) {
        // void delete(T entity)
        try (MethodCreator mc = cc.getMethodCreator("delete", void.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doDelete", void.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnVoid();
        }
    }

    private void generateDeleteById(ClassCreator cc) {
        // void deleteById(K id)
        try (MethodCreator mc = cc.getMethodCreator("deleteById", void.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doDeleteById", void.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnVoid();
        }
    }

    private void generateDeleteAll(ClassCreator cc) {
        // void deleteAll(List<? extends T> entities)
        try (MethodCreator mc = cc.getMethodCreator("deleteAll", void.class, List.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doDeleteAll", void.class, List.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnVoid();
        }
    }

    private void generateDeleteAllNoArg(ClassCreator cc) {
        // void deleteAll() — no-arg, clears entire collection
        try (MethodCreator mc = cc.getMethodCreator("deleteAll", void.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doDeleteAllNoArg", void.class),
                    mc.getThis());
            mc.returnVoid();
        }
    }

    // -- CrudRepository method generation --

    private void generateInsert(ClassCreator cc) {
        try (MethodCreator mc = cc.getMethodCreator("insert", Object.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doInsert", Object.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateInsertAll(ClassCreator cc) {
        try (MethodCreator mc = cc.getMethodCreator("insertAll", List.class, List.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doInsertAll", List.class, List.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateUpdate(ClassCreator cc) {
        try (MethodCreator mc = cc.getMethodCreator("update", Object.class, Object.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doUpdate", Object.class, Object.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateUpdateAll(ClassCreator cc) {
        try (MethodCreator mc = cc.getMethodCreator("updateAll", List.class, List.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doUpdateAll", List.class, List.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    // -- MorphiumRepository method generation --

    private void generateDistinct(ClassCreator cc) {
        // List<Object> distinct(String fieldName)
        try (MethodCreator mc = cc.getMethodCreator("distinct", List.class, String.class)) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doDistinct", List.class, String.class),
                    mc.getThis(), mc.getMethodParam(0));
            mc.returnValue(result);
        }
    }

    private void generateMorphium(ClassCreator cc) {
        // Morphium morphium()
        try (MethodCreator mc = cc.getMethodCreator("morphium",
                "de.caluga.morphium.Morphium")) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doMorphium", "de.caluga.morphium.Morphium"),
                    mc.getThis());
            mc.returnValue(result);
        }
    }

    private void generateQuery(ClassCreator cc) {
        // Query<T> query()
        try (MethodCreator mc = cc.getMethodCreator("query",
                "de.caluga.morphium.query.Query")) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeVirtualMethod(
                    MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                            "doQuery", "de.caluga.morphium.query.Query"),
                    mc.getThis());
            mc.returnValue(result);
        }
    }

    // -----------------------------------------------------------------
    // Custom query method generation
    // -----------------------------------------------------------------

    private void generateCustomQueryMethods(ClassCreator cc,
                                            ClassInfo repoInterface,
                                            IndexView index,
                                            String entityClassName,
                                            Set<String> entityFields,
                                            BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        // repoInterface.methods() only returns methods DECLARED directly on repoInterface --
        // an abstract method inherited from a custom super-interface (e.g. a shared
        // "interface WithAudit { List<T> findByAuditor(String who); }" that a @Repository
        // interface extends alongside BasicRepository/CrudRepository) was invisible to this
        // loop entirely, so it was never generated, never validated, and silently left
        // abstract on the generated class -- surfacing only as an AbstractMethodError the
        // first time a caller actually invoked it. Walk the full interface hierarchy (same
        // interfaceTypes() traversal pattern used by resolveFromType()/implementsInterface()
        // below) to also pick up methods declared on custom super-interfaces. The standard
        // Jakarta Data / Morphium repository interfaces are excluded from this walk since
        // their methods are the well-known CRUD methods already delegated to
        // AbstractMorphiumRepository (see CRUD_METHODS) -- walking into them would otherwise
        // flag e.g. BasicRepository's own abstract methods as "unsupported".
        Collection<MethodInfo> repositoryMethods = allMethods(repoInterface, index);

        // MOR-077: one method can work on another entity than the primary one of the repository
        String primaryEntity = entityClassName;
        Map<String, String> knownEntities = JandexEntities.known(repositoryMethods, primaryEntity, index);

        for (MethodInfo method : repositoryMethods) {
            String name = method.name();

            // Skip standard CRUD methods and static methods
            if (CRUD_METHODS.contains(name)) continue;
            if (Modifier.isStatic(method.flags())) continue;

            // Skip anything that is NOT abstract: default methods and (Java 9+) private
            // interface helper methods both have a body and need no generated implementation.
            // Jandex's MethodInfo.isDefault() only recognizes "public && !static && !abstract"
            // -- a private interface method (legal since Java 9, always has a body) is neither
            // abstract NOR "default" by that definition, so guarding on isDefault() alone let a
            // private helper fall through every check below and hit the "unsupported method"
            // exception at the bottom of this loop, breaking the build for completely legal
            // user code. Guarding on "not abstract" catches default methods, private methods,
            // and static methods (already filtered above) alike.
            if (!method.isAbstract()) continue;

            // toString()/equals()/hashCode() redeclared as abstract (a legal, if unusual, way
            // to re-assert/narrow the Object contract in an interface) must NOT be generated
            // here -- they are implemented by Object itself on any concrete class, Gizmo's
            // ClassCreator already gives the generated class those inherited implementations,
            // and none of the generators below (Query/Find/Delete/Insert/Save/Update/derived)
            // has any notion of how to implement them.
            if (isObjectMethodRedeclaration(method)) continue;

            // @Insert, @Save, @Update and a @Delete that takes entities, under any name and in every shape (MOR-077)
            if (JandexEntities.lifecycleEntity(method, index) != null || method.hasAnnotation(INSERT_ANNOTATION) || method.hasAnnotation(SAVE_ANNOTATION)
                    || method.hasAnnotation(UPDATE_ANNOTATION)) {
                generateLifecycleMethod(cc, method);
                continue;
            }

            // the entity of this method: its statement, its result, or the primary entity of the repository
            String methodEntity = JandexEntities.forMethod(method, primaryEntity, knownEntities, index);
            Set<String> methodFields = entityFields;

            if (methodEntity != null && !methodEntity.equals(primaryEntity)) {
                ClassInfo methodEntityInfo = index.getClassByName(DotName.createSimple(methodEntity));
                methodFields = collectEntityFields(methodEntityInfo, index);
            }

            boolean needsEntity = method.hasAnnotation(ATOMIC_UPDATE_ANNOTATION) || method.hasAnnotation(QUERY_ANNOTATION) || method.hasAnnotation(FIND_ANNOTATION)
                    || method.hasAnnotation(DELETE_ANNOTATION) || MethodNameParser.isDerivedQueryName(name) || DerivedUpdate.isDerivedUpdateName(name);

            if (methodEntity == null && needsEntity) {
                throw new IllegalStateException("Unsupported repository method " + method.declaringClass().name() + "." + name + "() -- it does not say which entity it works on and the repository "
                        + "has no primary entity: name the entity in the statement (DELETE FROM Box), or take or return it");
            }

            // Morphium extension (MOR-021): one atomic update with structured assignments
            if (method.hasAnnotation(ATOMIC_UPDATE_ANNOTATION)) {
                generateAtomicUpdateMethod(cc, method, methodEntity, methodFields, properties(index, methodEntity));
                continue;
            }

            // Phase 5: @Query with JDQL
            if (method.hasAnnotation(QUERY_ANNOTATION)) {
                generateQueryAnnotatedMethod(cc, method, methodEntity, index, reflectiveClasses);
                continue;
            }

            // Phase 4: Check for annotation-based methods first
            if (method.hasAnnotation(FIND_ANNOTATION)) {
                generateFindAnnotatedMethod(cc, method, methodEntity, methodFields, properties(index, methodEntity));
                continue;
            }
            if (method.hasAnnotation(DELETE_ANNOTATION)) {
                generateDeleteAnnotatedMethod(cc, method, methodEntity);
                continue;
            }

            // Morphium extension (MOR-022): updateBy... is an atomic update that the name and the parameters describe
            if (DerivedUpdate.isDerivedUpdateName(name)) {
                generateAtomicUpdateMethod(cc, method, methodEntity, methodFields, properties(index, methodEntity));
                continue;
            }

            // Phase 2: Try to parse as query derivation method
            if (MethodNameParser.isDerivedQueryName(name)) {
                generateQueryMethod(cc, method, methodEntity, methodFields, properties(index, methodEntity));
                continue;
            }

            // No recognized pattern matched this abstract method. Silently skipping it would
            // leave an unimplemented abstract method on the generated class -- legal at class
            // load time, but any call to it throws AbstractMethodError at first use in
            // production. Fail the build instead, so an unsupported repository method is
            // caught at build time, not by a user hitting the endpoint.
            throw new IllegalStateException(
                    "Unsupported repository method " + method.declaringClass().name() + "." + name
                            + "() -- no @Query/@Find/@Delete/@Insert/@Save/@Update annotation and "
                            + "the method name doesn't match findBy*/countBy*/existsBy*/deleteBy*. "
                            + "Add one of these annotations, rename the method to match a supported "
                            + "derived-query pattern, or make the method default/static if it needs "
                            + "custom logic.");
        }
    }

    /**
     * Builds a per-method key ({@code name(paramType1,paramType2,...)}) used to de-duplicate
     * methods reachable via multiple interface paths (e.g. diamond inheritance) and to let a
     * declaration closer to {@code repoInterface} take precedence over one further up the
     * hierarchy with the same erased signature.
     */
    private String methodSignatureKey(MethodInfo method) {
        StringBuilder sb = new StringBuilder(method.name()).append('(');
        for (int i = 0; i < method.parametersCount(); i++) {
            if (i > 0) sb.append(',');
            sb.append(method.parameterType(i).name());
        }
        return sb.append(')').toString();
    }

    /**
     * Walks the interface hierarchy above {@code current} (breadth over super-interfaces),
     * adding any method not yet present in {@code methodsBySignature}. Standard Jakarta Data /
     * Morphium repository interfaces (DataRepository, BasicRepository, CrudRepository,
     * MorphiumRepository) are treated as a hierarchy dead-end: their own abstract methods are
     * the well-known CRUD operations handled elsewhere (delegated to
     * {@code AbstractMorphiumRepository}, see {@code CRUD_METHODS}), not "custom" methods that
     * need generation/validation here, so this walk must not descend into them.
     */
    private void collectInheritedCustomInterfaceMethods(ClassInfo current, IndexView index,
                                                          Set<String> visitedInterfaces,
                                                          Map<String, MethodInfo> methodsBySignature) {
        for (Type superType : current.interfaceTypes()) {
            DotName superName = superType.name();
            if (superName.equals(DATA_REPOSITORY) || superName.equals(BASIC_REPOSITORY)
                    || superName.equals(CRUD_REPOSITORY) || superName.equals(MORPHIUM_REPOSITORY)) {
                continue;
            }
            if (!visitedInterfaces.add(superName.toString())) {
                continue; // already visited (diamond inheritance) -- avoid infinite recursion
            }
            ClassInfo superInfo = index.getClassByName(superName);
            if (superInfo == null) {
                continue; // not in the Jandex index (e.g. a JDK/library interface) -- nothing to generate
            }
            for (MethodInfo m : superInfo.methods()) {
                methodsBySignature.putIfAbsent(methodSignatureKey(m), m);
            }
            collectInheritedCustomInterfaceMethods(superInfo, index, visitedInterfaces, methodsBySignature);
        }
    }

    /**
     * True if {@code method} is an abstract redeclaration of {@code toString()}, {@code equals(Object)},
     * or {@code hashCode()} -- i.e. it has the exact name and parameter signature of one of the
     * {@code java.lang.Object} methods a repository interface is legally allowed to re-assert as
     * abstract. Any concrete class (including a Gizmo-generated one) inherits Object's
     * implementation of these regardless, so such a redeclaration needs no method generation here.
     */
    private boolean isObjectMethodRedeclaration(MethodInfo method) {
        String name = method.name();
        int paramCount = method.parametersCount();
        if ("toString".equals(name) && paramCount == 0) return true;
        if ("hashCode".equals(name) && paramCount == 0) return true;
        if ("equals".equals(name) && paramCount == 1
                && method.parameterType(0).name().toString().equals("java.lang.Object")) {
            return true;
        }
        return false;
    }

    private void generateQueryMethod(ClassCreator cc,
                                     MethodInfo method,
                                     String entityClassName,
                                     Set<String> entityFields,
                                     JandexProperties properties) {
        String methodName = method.name();

        // Build orderBy spec from @OrderBy annotations
        String orderBySpec = buildOrderBySpec(method);

        // Detect async: CompletionStage<X> → unwrap X as effective return type
        Type returnType = method.returnType();
        boolean isAsync = isCompletionStage(returnType);
        Type effectiveReturnType = isAsync ? unwrapCompletionStage(returnType) : returnType;

        // Strip "Async" suffix for parsing (e.g. "findByStatusAsync" → "findByStatus")
        String parseableName = isAsync && methodName.endsWith("Async")
                ? methodName.substring(0, methodName.length() - 5) : methodName;

        // Parse method name at build time to validate it
        QueryDescriptor descriptor;
        try {
            descriptor = MethodNameParser.parseWith(parseableName, properties::resolve);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "Failed to parse repository method " + method.declaringClass().name()
                    + "." + methodName + ": " + e.getMessage(), e);
        }

        // the names of @OrderBy, which the runtime resolves (GH-695)
        if (!orderBySpec.isEmpty()) {
            for (String part : orderBySpec.split(",")) {
                try {
                    properties.resolveValue(part.split(":")[0]);
                } catch (IllegalArgumentException e) {
                    throw new IllegalStateException("@OrderBy on " + method.declaringClass().name() + "." + methodName + ": " + e.getMessage(), e);
                }
            }
        }

        // Detect dynamic Sort/Order/PageRequest/Limit parameters -- same convention as
        // generateFindAnnotatedMethod: these are matched by type, not by an annotation, so a
        // derived findBy*/countBy*/existsBy*/deleteBy* method can accept them too (Jakarta Data
        // does not restrict these parameter types to @Find methods).
        int sortParamIndex = -1;
        int orderParamIndex = -1;
        int pageRequestParamIndex = -1;
        int limitParamIndex = -1;
        for (int i = 0; i < method.parametersCount(); i++) {
            DotName paramTypeName = method.parameterType(i).name();
            if (isSortParameter(method.parameterType(i))) {
                sortParamIndex = i;
            } else if (paramTypeName.equals(ORDER_TYPE)) {
                orderParamIndex = i;
            } else if (paramTypeName.equals(PAGE_REQUEST_TYPE)) {
                pageRequestParamIndex = i;
            } else if (paramTypeName.equals(LIMIT_TYPE)) {
                limitParamIndex = i;
            }
        }
        boolean hasDynamicParam = sortParamIndex >= 0 || orderParamIndex >= 0
                || pageRequestParamIndex >= 0 || limitParamIndex >= 0;

        // Reject Limit/PageRequest on countBy*/existsBy*/deleteBy* at BUILD TIME (see PR #267
        // review / regression fix in QueryMethodBridge.executeQuery): a dynamic Sort/Order
        // argument on a non-FIND prefix is harmless to accept (there is no result list for it to
        // reorder, so QueryMethodBridge simply ignores it), but a Limit or PageRequest is
        // semantically meaningless there -- "the 3rd page of a delete" or "count, but only the
        // first 10 matches" has no sensible definition, and none of the underlying Morphium
        // primitives (countAll(), query.delete()) support a skip/limit-bounded variant anyway.
        // Rather than silently ignoring the parameter (which would surprise a caller who wrote
        // it expecting it to take effect) or raising an ambiguous runtime exception on first
        // call, fail the build immediately with a clear message, same pattern as the other
        // unsupported-signature checks in this method.
        if (descriptor.prefix() != QueryDescriptor.Prefix.FIND
                && (pageRequestParamIndex >= 0 || limitParamIndex >= 0)) {
            throw new IllegalStateException(
                    "Unsupported repository method " + method.declaringClass().name() + "." + methodName
                            + "() -- a " + (pageRequestParamIndex >= 0 ? "PageRequest" : "Limit")
                            + " parameter is not supported on a " + descriptor.prefix().name().toLowerCase(Locale.ROOT)
                            + "By* method (" + methodName + "). Paging/limiting a count, existence check, or "
                            + "bulk delete is not sensibly definable. Remove the parameter, or restructure the "
                            + "method as a findBy* query and apply count()/isEmpty()/delete() logic in application "
                            + "code instead.");
        }

        // findFirstBy... / findFirst3By... has its own limit (MOR-079); the specification does not combine it with a Limit or PageRequest parameter
        if (descriptor.limit() > 0 && (pageRequestParamIndex >= 0 || limitParamIndex >= 0)) {
            throw new IllegalStateException(
                    "Unsupported repository method " + method.declaringClass().name() + "." + methodName
                            + "() -- findFirst... cannot be combined with a " + (pageRequestParamIndex >= 0 ? "PageRequest" : "Limit")
                            + " parameter. Use findBy... with the parameter, or drop it.");
        }

        // Determine return type for the descriptor (based on effective/inner type)
        boolean returnsPage = effectiveReturnType.name().equals(PAGE_TYPE);
        boolean returnsOptional = isOptional(effectiveReturnType);
        boolean returnsStream = isStream(effectiveReturnType);
        boolean returnsCursoredPage = effectiveReturnType.name().equals(CURSORED_PAGE_TYPE);
        boolean returnsSingle = !isList(effectiveReturnType) && !returnsStream
                && !returnsOptional && !returnsPage && !returnsCursoredPage
                && descriptor.prefix() == QueryDescriptor.Prefix.FIND;

        if (returnsCursoredPage && pageRequestParamIndex < 0) {
            throw new IllegalStateException(
                    "Unsupported repository method " + method.declaringClass().name() + "." + methodName
                            + "() -- a CursoredPage result needs a PageRequest parameter: the page request carries the size and the cursor.");
        }

        // Build actual parameter type descriptors from the Jandex method info
        String[] paramTypeNames = new String[method.parametersCount()];
        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }
        String returnTypeName = toDescriptorName(returnType);

        try (MethodCreator mc = cc.getMethodCreator(
                MethodDescriptor.ofMethod(cc.getClassName(), methodName,
                        returnTypeName, paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);

            // Build args array: Object[] args = new Object[] { param0, param1, ... }
            ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));
            for (int i = 0; i < method.parametersCount(); i++) {
                ResultHandle param = mc.getMethodParam(i);
                // Box primitives if needed
                Type paramType = method.parameterType(i);
                if (paramType.kind() == Type.Kind.PRIMITIVE) {
                    param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                }
                mc.writeArrayValue(argsArray, i, param);
            }

            // Determine if this is a deleteBy* returning boolean (needs count-to-boolean conversion)
            boolean returnsBoolean = effectiveReturnType.kind() == Type.Kind.PRIMITIVE
                    && effectiveReturnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.BOOLEAN
                    && descriptor.prefix() == QueryDescriptor.Prefix.DELETE;

            ResultHandle methodNameHandle = mc.load(parseableName);
            ResultHandle returnsSingleHandle = mc.load(returnsSingle);
            ResultHandle returnsOptionalHandle = mc.load(returnsOptional);
            ResultHandle returnsBooleanHandle = mc.load(returnsBoolean);
            ResultHandle returnsStreamHandle = mc.load(returnsStream);
            ResultHandle orderBySpecHandle = mc.load(orderBySpec);
            ResultHandle thisHandle = repository(mc, entityClassName);

            String bridgeMethod = isAsync ? "executeQueryAsync" : "executeQuery";
            Class<?> bridgeReturnType = isAsync ? CompletionStage.class : Object.class;

            // Handle void return type (e.g., void deleteByStatus(...))
            if (returnType.kind() == Type.Kind.VOID) {
                mc.invokeStaticMethod(
                        MethodDescriptor.ofMethod(
                                QueryMethodBridge.class,
                                "executeQuery",
                                Object.class,
                                AbstractMorphiumRepository.class,
                                String.class,
                                Object[].class,
                                boolean.class,
                                boolean.class,
                                boolean.class,
                                boolean.class,
                                String.class),
                        thisHandle, methodNameHandle, argsArray, returnsSingleHandle,
                        returnsOptionalHandle, returnsBooleanHandle, returnsStreamHandle,
                        orderBySpecHandle);
                mc.returnVoid();
            } else {
                ResultHandle result;
                if (hasDynamicParam) {
                    ResultHandle sortIdxHandle = mc.load(sortParamIndex);
                    ResultHandle orderIdxHandle = mc.load(orderParamIndex);
                    ResultHandle pageRequestIdxHandle = mc.load(pageRequestParamIndex);
                    ResultHandle limitIdxHandle = mc.load(limitParamIndex);
                    // the overload with the flag for a CursoredPage result (MOR-086)
                    result = mc.invokeStaticMethod(
                            MethodDescriptor.ofMethod(
                                    QueryMethodBridge.class,
                                    bridgeMethod,
                                    bridgeReturnType,
                                    AbstractMorphiumRepository.class,
                                    String.class,
                                    Object[].class,
                                    boolean.class,
                                    boolean.class,
                                    boolean.class,
                                    boolean.class,
                                    String.class,
                                    int.class,
                                    int.class,
                                    int.class,
                                    int.class,
                                    boolean.class),
                            thisHandle, methodNameHandle, argsArray, returnsSingleHandle,
                            returnsOptionalHandle, returnsBooleanHandle, returnsStreamHandle,
                            orderBySpecHandle, sortIdxHandle, orderIdxHandle,
                            pageRequestIdxHandle, limitIdxHandle, mc.load(returnsCursoredPage));
                } else {
                    result = mc.invokeStaticMethod(
                            MethodDescriptor.ofMethod(
                                    QueryMethodBridge.class,
                                    bridgeMethod,
                                    bridgeReturnType,
                                    AbstractMorphiumRepository.class,
                                    String.class,
                                    Object[].class,
                                    boolean.class,
                                    boolean.class,
                                    boolean.class,
                                    boolean.class,
                                    String.class),
                            thisHandle, methodNameHandle, argsArray, returnsSingleHandle,
                            returnsOptionalHandle, returnsBooleanHandle, returnsStreamHandle,
                            orderBySpecHandle);
                }

                // Unbox/cast the result to the declared return type (skip for async — returns CompletionStage)
                if (!isAsync && returnType.kind() == Type.Kind.PRIMITIVE) {
                    result = unboxPrimitive(mc, result, returnType.asPrimitiveType());
                }

                if (!isAsync) {
                    result = adaptArrayResult(mc, result, returnType);
                }

                mc.returnValue(result);
            }
        }

        log.infof("Generated query-derivation method: %s.%s%s → %s (conditions: %d, orderBy: %s)",
                method.declaringClass().name(), methodName,
                isAsync ? " (async)" : "",
                descriptor.prefix().name().toLowerCase(Locale.ROOT),
                descriptor.conditions().size(),
                orderBySpec.isEmpty() ? "none" : orderBySpec);
    }

    private String toDescriptorName(Type type) {
        if (type.kind() == Type.Kind.PRIMITIVE) {
            return type.asPrimitiveType().primitive().name().toLowerCase(Locale.ROOT);
        }
        return type.name().toString();
    }

    private ResultHandle boxPrimitive(MethodCreator mc, ResultHandle value,
                                       PrimitiveType ptype) {
        return switch (ptype.primitive()) {
            case DOUBLE -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Double.class, "valueOf", Double.class, double.class), value);
            case FLOAT -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Float.class, "valueOf", Float.class, float.class), value);
            case LONG -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Long.class, "valueOf", Long.class, long.class), value);
            case INT -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Integer.class, "valueOf", Integer.class, int.class), value);
            case SHORT -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Short.class, "valueOf", Short.class, short.class), value);
            case BYTE -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Byte.class, "valueOf", Byte.class, byte.class), value);
            case CHAR -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Character.class, "valueOf", Character.class, char.class), value);
            case BOOLEAN -> mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(Boolean.class, "valueOf", Boolean.class, boolean.class), value);
            default -> value;
        };
    }

    private ResultHandle unboxPrimitive(MethodCreator mc, ResultHandle value,
                                         PrimitiveType ptype) {
        return switch (ptype.primitive()) {
            case LONG -> {
                ResultHandle cast = mc.checkCast(value, Long.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Long.class, "longValue", long.class), cast);
            }
            case DOUBLE -> {
                ResultHandle cast = mc.checkCast(value, Double.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Double.class, "doubleValue", double.class), cast);
            }
            case INT -> {
                ResultHandle cast = mc.checkCast(value, Integer.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Integer.class, "intValue", int.class), cast);
            }
            case BOOLEAN -> {
                ResultHandle cast = mc.checkCast(value, Boolean.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Boolean.class, "booleanValue", boolean.class), cast);
            }
            case FLOAT -> {
                ResultHandle cast = mc.checkCast(value, Float.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Float.class, "floatValue", float.class), cast);
            }
            case SHORT -> {
                ResultHandle cast = mc.checkCast(value, Short.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Short.class, "shortValue", short.class), cast);
            }
            case BYTE -> {
                ResultHandle cast = mc.checkCast(value, Byte.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Byte.class, "byteValue", byte.class), cast);
            }
            case CHAR -> {
                ResultHandle cast = mc.checkCast(value, Character.class);
                yield mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(Character.class, "charValue", char.class), cast);
            }
            default -> value;
        };
    }

    // -----------------------------------------------------------------
    // Phase 4: @Find, @Delete, @Insert, @Save, @Update generation
    // -----------------------------------------------------------------

    /**
     * Generates implementation for a {@code @Find} annotated method.
     * Parameters annotated with {@code @By} become equality conditions.
     * Special parameters (Sort, Order, PageRequest, Limit) are detected by type.
     */
    /**
     * Fails the build for a Jakarta Data 1.1 feature that the generated {@code @Find}, {@code @Delete} and {@code @Query} methods do not implement (MOR-019):
     * {@code @Is}, a constraint or {@code Restriction} parameter and {@code @First}. Without this check the parameter would be bound as an equality. The check
     * works on the names in the Jandex index, so it does not need the 1.1 API.
     */
    private void rejectUnsupportedParameterStyles(MethodInfo method) {
        List<String> methodAnnotations = new ArrayList<>();
        List<List<String>> parameterAnnotations = new ArrayList<>();

        for (int i = 0; i < method.parametersCount(); i++) {
            parameterAnnotations.add(new ArrayList<>());
        }

        for (AnnotationInstance annotation : method.annotations()) {
            if (annotation.target().kind() == org.jboss.jandex.AnnotationTarget.Kind.METHOD) {
                methodAnnotations.add(annotation.name().toString());
            } else if (annotation.target().kind() == org.jboss.jandex.AnnotationTarget.Kind.METHOD_PARAMETER) {
                int position = annotation.target().asMethodParameter().position();

                if (position >= 0 && position < parameterAnnotations.size()) {
                    parameterAnnotations.get(position).add(annotation.name().toString());
                }
            }
        }

        List<UnsupportedParameterStyles.Param> params = new ArrayList<>();

        for (int i = 0; i < method.parametersCount(); i++) {
            params.add(new UnsupportedParameterStyles.Param(method.parameterType(i).name().toString(), parameterAnnotations.get(i)));
        }

        String problem = UnsupportedParameterStyles.check(method.declaringClass().name() + "." + method.name(), methodAnnotations, params);

        if (problem != null) {
            throw new IllegalStateException(problem);
        }
    }

    private void generateFindAnnotatedMethod(ClassCreator cc, MethodInfo method,
                                              String entityClassName,
                                              Set<String> entityFields, JandexProperties properties) {
        rejectUnsupportedParameterStyles(method);
        // Build conditions spec and identify special params
        StringBuilder conditionsSpec = new StringBuilder();
        int conditionCount = 0;
        int sortParamIndex = -1;
        int orderParamIndex = -1;
        int pageRequestParamIndex = -1;
        int limitParamIndex = -1;

        for (int i = 0; i < method.parametersCount(); i++) {
            Type paramType = method.parameterType(i);
            DotName paramTypeName = paramType.name();

            // Check for special parameter types
            if (isSortParameter(method.parameterType(i))) {
                sortParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(ORDER_TYPE)) {
                orderParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(PAGE_REQUEST_TYPE)) {
                pageRequestParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(LIMIT_TYPE)) {
                limitParamIndex = i;
                continue;
            }

            // Check for @By annotation; fall back to method parameter name
            // if compiled with -parameters (Jakarta Data spec §4.6.1)
            AnnotationInstance byAnn = method.parameters().get(i).annotation(BY_ANNOTATION);
            String fieldName = null;
            if (byAnn != null) {
                fieldName = byAnn.value().asString();
            } else {
                String methodParamName = method.parameters().get(i).name();
                if (methodParamName != null) {
                    fieldName = methodParamName;
                }
            }
            if (fieldName == null) {
                throw namelessParameter("@Find", method, i);
            }

            warnIfUnknownProperty(method, i, fieldName, entityClassName, properties);
            if (conditionsSpec.length() > 0) conditionsSpec.append(",");
            conditionsSpec.append(fieldName).append(":").append(i);
            conditionCount++;
        }

        // Build orderBy spec from @OrderBy annotations
        String orderBySpec = buildOrderBySpec(method);

        // Detect async: CompletionStage<X> → unwrap X as effective return type
        Type returnType = method.returnType();
        boolean isAsync = isCompletionStage(returnType);
        Type effectiveReturnType = isAsync ? unwrapCompletionStage(returnType) : returnType;

        // Determine return type (based on effective/inner type)
        boolean returnsOptional = isOptional(effectiveReturnType);
        boolean returnsCursoredPage = effectiveReturnType.name().equals(CURSORED_PAGE_TYPE);
        boolean returnsStream = isStream(effectiveReturnType);
        boolean returnsSingle = !isList(effectiveReturnType) && !returnsStream
                && !returnsOptional
                && !effectiveReturnType.name().equals(PAGE_TYPE)
                && !returnsCursoredPage;

        // Warn if CursoredPage method lacks @Id field in @OrderBy
        if (returnsCursoredPage && !orderBySpec.isEmpty()) {
            warnIfMissingIdInOrderBy(method, orderBySpec, entityClassName, entityFields);
        }

        // Build parameter type descriptors
        String[] paramTypeNames = new String[method.parametersCount()];
        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }
        String returnTypeName = toDescriptorName(returnType);

        String bridgeMethod = isAsync ? "executeFindAsync" : "executeFind";
        Class<?> bridgeReturnType = isAsync ? CompletionStage.class : Object.class;

        try (MethodCreator mc = cc.getMethodCreator(
                MethodDescriptor.ofMethod(cc.getClassName(), method.name(),
                        returnTypeName, paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);

            // Build args array
            ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));
            for (int i = 0; i < method.parametersCount(); i++) {
                ResultHandle param = mc.getMethodParam(i);
                Type paramType = method.parameterType(i);
                if (paramType.kind() == Type.Kind.PRIMITIVE) {
                    param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                }
                mc.writeArrayValue(argsArray, i, param);
            }

            ResultHandle result = mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(
                            FindMethodBridge.class,
                            bridgeMethod,
                            bridgeReturnType,
                            AbstractMorphiumRepository.class,
                            String.class, String.class,
                            int.class, int.class, int.class, int.class,
                            Object[].class, boolean.class, boolean.class, boolean.class, boolean.class),
                    repository(mc, entityClassName),
                    mc.load(conditionsSpec.toString()),
                    mc.load(orderBySpec),
                    mc.load(sortParamIndex),
                    mc.load(orderParamIndex),
                    mc.load(pageRequestParamIndex),
                    mc.load(limitParamIndex),
                    argsArray,
                    mc.load(returnsSingle),
                    mc.load(returnsOptional),
                    mc.load(returnsCursoredPage),
                    mc.load(returnsStream));

            if (!isAsync && returnType.kind() == Type.Kind.PRIMITIVE) {
                result = unboxPrimitive(mc, result, returnType.asPrimitiveType());
            }


            if (!isAsync) {

                result = adaptArrayResult(mc, result, returnType);

            }

            mc.returnValue(result);
        }

        log.infof("Generated @Find method: %s.%s%s → find (conditions: %d, orderBy: %s)",
                method.declaringClass().name(), method.name(),
                isAsync ? " (async)" : "",
                conditionCount,
                orderBySpec.isEmpty() ? "none" : orderBySpec);
    }

    /**
     * Generates implementation for a {@code @Delete} annotated method.
     * If the method has {@code @By} parameters, deletes matching entities.
     * If the method has a single entity parameter, delegates to doDelete().
     */
    private void generateDeleteAnnotatedMethod(ClassCreator cc, MethodInfo method,
                                                String entityClassName) {
        rejectUnsupportedParameterStyles(method);
        // Check if this is entity-parameter delete or @By-condition delete
        boolean hasByParams = false;
        StringBuilder conditionsSpec = new StringBuilder();
        for (int i = 0; i < method.parametersCount(); i++) {
            // Check for @By annotation; fall back to method parameter name if compiled with
            // -parameters (Jakarta Data spec §4.6.1) -- same pattern as generateFindAnnotatedMethod.
            // Without this fallback, a @Delete method relying on parameter names alone gets
            // hasByParams=false, is (mis)treated as an entity-parameter delete, and ends up
            // calling doDelete(someString) at runtime -- attempting to delete a String as if
            // it were an entity.
            //
            // Exception: the parameter-name fallback must NOT fire for an entity-shaped
            // parameter (the entity itself, an array of it, or a List/Collection/Iterable of
            // it). Jakarta Data defines such a parameter as a lifecycle delete-by-entity
            // parameter, not a condition (jakarta.data-api Delete javadoc). Applying the
            // fallback there previously built a bogus query such as {customer: <entity>}, which
            // never matches anything -- query.delete() silently deletes zero documents and the
            // method returns normally: a silent data-loss bug. An explicit @By annotation is
            // always honoured, even on an entity-typed parameter, since the developer opted in
            // deliberately.
            AnnotationInstance byAnn = method.parameters().get(i).annotation(BY_ANNOTATION);
            String fieldName = null;
            if (byAnn != null) {
                fieldName = byAnn.value().asString();
            } else if (!isEntityParameter(method.parameterType(i), entityClassName)) {
                String methodParamName = method.parameters().get(i).name();
                if (methodParamName != null) {
                    fieldName = methodParamName;
                } else if (!isSpecialParameter(method.parameterType(i))) {
                    // left out of the conditions, the delete would run without it
                    throw namelessParameter("@Delete", method, i);
                }
            }
            if (fieldName != null) {
                hasByParams = true;
                if (conditionsSpec.length() > 0) conditionsSpec.append(",");
                conditionsSpec.append(fieldName).append(":").append(i);
            }
        }

        // Jakarta Data does not specify mixing an entity delete-lifecycle parameter with
        // parameter/@By conditions in the same @Delete method (jakarta.data-api Delete javadoc:
        // a method has either exactly one such entity parameter, or condition parameters). Since
        // there is no defined semantics for the mix, reject it at build time rather than silently
        // picking one interpretation.
        boolean hasEntityParam = false;
        for (int i = 0; i < method.parametersCount(); i++) {
            if (isEntityParameter(method.parameterType(i), entityClassName)) {
                hasEntityParam = true;
                break;
            }
        }
        if (hasEntityParam && hasByParams) {
            throw new IllegalStateException(
                    "Unsupported @Delete method " + method.declaringClass().name() + "."
                            + method.name() + "() -- mixes an entity-typed parameter with "
                            + "parameter/@By-condition parameters. Jakarta Data does not specify "
                            + "this combination: a @Delete method must have either exactly one "
                            + "entity/List<entity>/entity[] lifecycle parameter, or "
                            + "parameter/@By-condition parameters, but not both. Split this into "
                            + "two separate methods.");
        }

        String[] paramTypeNames = new String[method.parametersCount()];
        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }
        String returnTypeName = toDescriptorName(method.returnType());

        if (hasByParams) {
            // Delete by conditions
            Type returnType = method.returnType();
            boolean returnsCount = returnType.kind() == Type.Kind.PRIMITIVE
                    && (returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.LONG
                        || returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.INT);

            // Jakarta Data restricts a parameter-based (i.e. condition-driven) @Delete method to
            // void, int, or long return types (jakarta.data-api 1.0.1, @Delete javadoc: "the
            // return type must be void, or a numeric type... int or long"). Any other return
            // type -- boolean, Integer, Long, or anything else -- previously fell through to the
            // "void" branch below: the generated bytecode called the void-returning
            // executeAnnotatedDelete bridge and then executed a bare "return" for a method whose
            // descriptor promises a non-void value, which is invalid bytecode and throws
            // VerifyError the first time the class is loaded, not at build time. Reject it here
            // with a clear build-time message instead.
            boolean returnsVoid = returnType.kind() == Type.Kind.VOID;
            if (!returnsVoid && !returnsCount) {
                throw new IllegalStateException(
                        "Unsupported @Delete method " + method.declaringClass().name() + "."
                                + method.name() + "() -- return type " + returnType
                                + " is not supported for a parameter/@By-condition @Delete method. "
                                + "Jakarta Data only allows void, int, or long here (the deleted-record "
                                + "count for int/long, or the count discarded for void). "
                                + "Change the return type to void, int, or long.");
            }
            try (MethodCreator mc = cc.getMethodCreator(
                    MethodDescriptor.ofMethod(cc.getClassName(), method.name(),
                            returnTypeName, paramTypeNames))) {
                mc.setModifiers(Modifier.PUBLIC);

                ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));
                for (int i = 0; i < method.parametersCount(); i++) {
                    ResultHandle param = mc.getMethodParam(i);
                    Type paramType = method.parameterType(i);
                    if (paramType.kind() == Type.Kind.PRIMITIVE) {
                        param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                    }
                    mc.writeArrayValue(argsArray, i, param);
                }

                if (returnsCount) {
                    // int/long: Jakarta Data requires the deleted-record count to be returned
                    // (@Delete Javadoc: "If the method return type is int or long, the method
                    // must return the number of deleted records").
                    ResultHandle count = mc.invokeStaticMethod(
                            MethodDescriptor.ofMethod(
                                    FindMethodBridge.class,
                                    "executeAnnotatedDeleteCounted",
                                    long.class,
                                    AbstractMorphiumRepository.class,
                                    String.class, Object[].class),
                            repository(mc, entityClassName),
                            mc.load(conditionsSpec.toString()),
                            argsArray);
                    if (returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.INT) {
                        ResultHandle asInt = mc.invokeStaticMethod(
                                MethodDescriptor.ofMethod(Math.class, "toIntExact", int.class, long.class),
                                count);
                        mc.returnValue(asInt);
                    } else {
                        mc.returnValue(count);
                    }
                } else {
                    // void: Jakarta Data permits (and this is the common case) discarding the count.
                    mc.invokeStaticMethod(
                            MethodDescriptor.ofMethod(
                                    FindMethodBridge.class,
                                    "executeAnnotatedDelete",
                                    void.class,
                                    AbstractMorphiumRepository.class,
                                    String.class, Object[].class),
                            repository(mc, entityClassName),
                            mc.load(conditionsSpec.toString()),
                            argsArray);
                    mc.returnVoid();
                }
            }
        } else {
            // Single entity parameter → delegate to doDelete
            try (MethodCreator mc = cc.getMethodCreator(
                    MethodDescriptor.ofMethod(cc.getClassName(), method.name(),
                            returnTypeName, paramTypeNames))) {
                mc.setModifiers(Modifier.PUBLIC);
                mc.invokeVirtualMethod(
                        MethodDescriptor.ofMethod(AbstractMorphiumRepository.class,
                                "doDelete", void.class, Object.class),
                        repository(mc, entityClassName), mc.getMethodParam(0));
                mc.returnVoid();
            }
        }

        log.infof("Generated @Delete method: %s.%s", method.declaringClass().name(), method.name());
    }

    /**
     * Builds the orderBy spec string from {@code @OrderBy} annotations on a method.
     */
    private String buildOrderBySpec(MethodInfo method) {
        StringBuilder sb = new StringBuilder();

        // Check for @OrderBy.List (repeatable container)
        AnnotationInstance listAnn = method.annotation(ORDER_BY_LIST_ANNOTATION);
        if (listAnn != null) {
            for (AnnotationInstance orderBy : listAnn.value().asNestedArray()) {
                if (sb.length() > 0) sb.append(",");
                sb.append(orderBy.value().asString());
                sb.append(":");
                sb.append(isDescending(orderBy) ? "DESC" : "ASC");
            }
            return sb.toString();
        }

        // Check for single @OrderBy
        AnnotationInstance orderBy = method.annotation(ORDER_BY_ANNOTATION);
        if (orderBy != null) {
            sb.append(orderBy.value().asString());
            sb.append(":");
            sb.append(isDescending(orderBy) ? "DESC" : "ASC");
        }

        return sb.toString();
    }

    private boolean isDescending(AnnotationInstance orderBy) {
        var val = orderBy.value("descending");
        return val != null && val.asBoolean();
    }

    // -----------------------------------------------------------------
    // Phase 5: @Query with JDQL generation
    // -----------------------------------------------------------------

    /**
     * Generates implementation for a {@code @Query} annotated method.
     * Extracts the JDQL string and builds a {@code @Param} name-to-index mapping.
     * Special parameters (Sort, Order, PageRequest, Limit) are detected by type.
     */
    private void generateQueryAnnotatedMethod(ClassCreator cc, MethodInfo method,
                                               String entityClassName,
                                               IndexView index,
                                               BuildProducer<ReflectiveClassBuildItem> reflectiveClasses) {
        rejectUnsupportedParameterStyles(method);
        // Extract JDQL string from @Query annotation
        AnnotationInstance queryAnn = method.annotation(QUERY_ANNOTATION);
        String jdql = queryAnn.value().asString();

        // Build-time validation: reject MongoDB JSON syntax and positional parameters
        validateJdqlSyntax(jdql, method);

        // DELETE FROM (MOR-017) and UPDATE ... SET (MOR-018) are statements of their own: they return a count, not entities
        if (JdqlDelete.is(jdql)) {
            generateJdqlWriteMethod(cc, method, entityClassName, jdql, false);
            return;
        }
        if (JdqlUpdate.is(jdql)) {
            generateJdqlWriteMethod(cc, method, entityClassName, jdql, true);
            return;
        }

        // Build @Param name-to-index mapping and detect special params
        StringBuilder paramMapSpec = new StringBuilder();
        int sortParamIndex = -1;
        int orderParamIndex = -1;
        int pageRequestParamIndex = -1;
        int limitParamIndex = -1;

        List<MethodParameterInfo> params = method.parameters();
        for (int i = 0; i < method.parametersCount(); i++) {
            Type paramType = method.parameterType(i);
            DotName paramTypeName = paramType.name();

            // Check for special parameter types
            if (isSortParameter(method.parameterType(i))) {
                sortParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(ORDER_TYPE)) {
                orderParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(PAGE_REQUEST_TYPE)) {
                pageRequestParamIndex = i;
                continue;
            }
            if (paramTypeName.equals(LIMIT_TYPE)) {
                limitParamIndex = i;
                continue;
            }

            // Check for @Param annotation; fall back to method parameter name
            // if compiled with -parameters (Jakarta Data spec §4.6.1)
            AnnotationInstance paramAnn = params.get(i).annotation(PARAM_ANNOTATION);
            String paramName = null;
            if (paramAnn != null) {
                paramName = paramAnn.value().asString();
            } else {
                String methodParamName = params.get(i).name();
                if (methodParamName != null) {
                    paramName = methodParamName;
                }
            }
            if (paramName != null) {
                if (paramMapSpec.length() > 0) paramMapSpec.append(",");
                paramMapSpec.append(paramName).append(":").append(i);
            }
        }

        // Build orderBy spec from @OrderBy annotations (used by CursoredPage)
        String orderBySpec = buildOrderBySpec(method);

        // Detect async: CompletionStage<X> → unwrap X as effective return type
        Type returnType = method.returnType();
        boolean isAsync = isCompletionStage(returnType);
        Type effectiveReturnType = isAsync ? unwrapCompletionStage(returnType) : returnType;

        // Determine return type characteristics (based on effective/inner type)
        boolean returnsOptional = isOptional(effectiveReturnType);
        boolean returnsCursoredPage = effectiveReturnType.name().equals(CURSORED_PAGE_TYPE);
        boolean returnsStream = isStream(effectiveReturnType);
        boolean returnsSingle = !isList(effectiveReturnType) && !returnsStream
                && !returnsOptional
                && !effectiveReturnType.name().equals(PAGE_TYPE)
                && !returnsCursoredPage;
        boolean returnsCount = effectiveReturnType.kind() == Type.Kind.PRIMITIVE
                && effectiveReturnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.LONG;
        boolean returnsBoolean = effectiveReturnType.kind() == Type.Kind.PRIMITIVE
                && effectiveReturnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.BOOLEAN;

        // The class of the elements of the result: a record maps a GROUP BY result, another class that is not the entity means that SELECT field answers the
        // values of the field (MOR-083)
        String resultRecordClass = resultElementClass(effectiveReturnType, entityClassName);

        if (resultRecordClass != null) {
            ClassInfo elementInfo = index.getClassByName(DotName.createSimple(resultRecordClass));

            if (elementInfo != null && elementInfo.superName() != null && elementInfo.superName().toString().equals("java.lang.Record")) {
                reflectiveClasses.produce(ReflectiveClassBuildItem.builder(resultRecordClass).constructors(true).methods(true).build());
            }
        }

        // Build parameter type descriptors
        String[] paramTypeNames = new String[method.parametersCount()];
        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }
        String returnTypeName = toDescriptorName(returnType);

        String bridgeMethod = isAsync ? "executeJdqlAsync" : "executeJdql";
        Class<?> bridgeReturnType = isAsync ? CompletionStage.class : Object.class;

        try (MethodCreator mc = cc.getMethodCreator(
                MethodDescriptor.ofMethod(cc.getClassName(), method.name(),
                        returnTypeName, paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);

            // Build args array
            ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));
            for (int i = 0; i < method.parametersCount(); i++) {
                ResultHandle param = mc.getMethodParam(i);
                Type paramType = method.parameterType(i);
                if (paramType.kind() == Type.Kind.PRIMITIVE) {
                    param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                }
                mc.writeArrayValue(argsArray, i, param);
            }

            ResultHandle result = mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(
                            JdqlMethodBridge.class,
                            bridgeMethod,
                            bridgeReturnType,
                            AbstractMorphiumRepository.class,
                            String.class, String.class,
                            int.class, int.class, int.class, int.class,
                            Object[].class,
                            boolean.class, boolean.class, boolean.class, boolean.class,
                            boolean.class, String.class, boolean.class,
                            String.class),
                    repository(mc, entityClassName),
                    mc.load(jdql),
                    mc.load(paramMapSpec.toString()),
                    mc.load(sortParamIndex),
                    mc.load(orderParamIndex),
                    mc.load(pageRequestParamIndex),
                    mc.load(limitParamIndex),
                    argsArray,
                    mc.load(returnsSingle),
                    mc.load(returnsCount),
                    mc.load(returnsBoolean),
                    mc.load(returnsOptional),
                    mc.load(returnsCursoredPage),
                    mc.load(orderBySpec),
                    mc.load(returnsStream),
                    resultRecordClass != null ? mc.load(resultRecordClass) : mc.loadNull());

            // Unbox primitive return types (skip for async — returns CompletionStage)
            if (!isAsync && returnType.kind() == Type.Kind.PRIMITIVE) {
                result = unboxPrimitive(mc, result, returnType.asPrimitiveType());
            }

            if (!isAsync) {
                result = adaptArrayResult(mc, result, returnType);
            }

            mc.returnValue(result);
        }

        log.infof("Generated @Query method: %s.%s%s → JDQL: %s", method.declaringClass().name(), method.name(),
                isAsync ? " (async)" : "", jdql == null || jdql.isBlank() ? "(no filter / find all)" : jdql);
    }

    /**
     * Generates a {@code @AtomicUpdate} method (MOR-021, a Morphium extension): one atomic update command through
     * {@link JdqlMethodBridge#executeAtomicCount} (return type void, boolean, int, long) or {@link JdqlMethodBridge#executeAtomicDocument} (the entity or an
     * Optional of it). The build fails for another return type, a special parameter, an unknown field, an assignment or a condition that names no method
     * parameter, an assignment that is not exactly one of param and value, an increment by a non-number, no assignment at all, {@code many} or an
     * order in the wrong form, and a condition that is not valid JDQL.
     */
    private void generateAtomicUpdateMethod(ClassCreator cc, MethodInfo method, String entityClassName, Set<String> entityFields, JandexProperties properties) {
        String where = method.declaringClass().name() + "." + method.name();
        // null for a derived update (MOR-022): the name and the parameters are the spec
        AnnotationInstance ann = method.annotation(ATOMIC_UPDATE_ANNOTATION);
        String prefix = ann != null ? "@AtomicUpdate on " + where + ": " : where + " (derived update): ";
        String condition = ann != null && ann.value("where") != null ? ann.value("where").asString() : "";
        boolean upsert = ann != null && ann.value("upsert") != null && ann.value("upsert").asBoolean();
        boolean many = ann != null && ann.value("many") != null && ann.value("many").asBoolean();
        String returns = ann != null && ann.value("returns") != null ? ann.value("returns").asEnum() : "AFTER";

        // the parameters: names (for the condition and the assignments), no special parameters
        StringBuilder paramMapSpec = new StringBuilder();
        Set<String> paramNames = new HashSet<>();
        List<MethodParameterInfo> params = method.parameters();

        for (int i = 0; i < method.parametersCount(); i++) {
            DotName type = method.parameterType(i).name();

            if (isSortParameter(method.parameterType(i)) || type.equals(ORDER_TYPE) || type.equals(PAGE_REQUEST_TYPE) || type.equals(LIMIT_TYPE)) {
                throw new IllegalStateException(prefix + "takes no Sort, Order, PageRequest or Limit parameter (use @OrderBy for the order)");
            }

            AnnotationInstance paramAnn = params.get(i).annotation(PARAM_ANNOTATION);
            String name = paramAnn != null ? paramAnn.value().asString() : params.get(i).name();

            if (name != null) {
                paramNames.add(name);

                if (paramMapSpec.length() > 0) {
                    paramMapSpec.append(",");
                }

                paramMapSpec.append(name).append(":").append(i);
            }
        }

        List<String> set = ann != null ? atomicAssignments(ann, "set", where) : List.of();
        List<String> setOnInsert = ann != null ? atomicAssignments(ann, "setOnInsert", where) : List.of();
        List<String> inc = ann != null ? atomicAssignments(ann, "inc", where) : List.of();

        // the return type chooses the form
        Type returnType = method.returnType();
        boolean returnsVoid = returnType.kind() == Type.Kind.VOID;
        PrimitiveType.Primitive primitive = returnType.kind() == Type.Kind.PRIMITIVE ? returnType.asPrimitiveType().primitive() : null;
        boolean returnsBoolean = primitive == PrimitiveType.Primitive.BOOLEAN;
        boolean returnsInt = primitive == PrimitiveType.Primitive.INT;
        boolean returnsLong = primitive == PrimitiveType.Primitive.LONG;
        boolean countForm = returnsVoid || returnsBoolean || returnsInt || returnsLong;
        boolean returnsOptional = isOptional(returnType) && returnType.kind() == Type.Kind.PARAMETERIZED_TYPE
                && returnType.asParameterizedType().arguments().get(0).name().toString().equals(entityClassName);
        boolean returnsEntity = returnType.name().toString().equals(entityClassName);

        if (!countForm && !returnsOptional && !returnsEntity) {
            throw new IllegalStateException(prefix + "the return type " + returnType + " is not supported. void, boolean, int or long give the count form "
                    + "(an update command), " + entityClassName + " or Optional<" + entityClassName + "> the find-and-modify form; collections, streams and everything else are refused");
        }

        String orderBySpec = buildOrderBySpec(method);

        AtomicUpdateSpec spec = ann != null
                ? new AtomicUpdateSpec(condition, set, setOnInsert, inc, upsert, many, de.caluga.morphium.query.ReturnDocument.valueOf(returns), orderBySpec, paramMapSpec.toString())
                : derivedUpdate(method, paramMapSpec.toString(), countForm, properties);
        AtomicUpdateSpec.Form form = countForm ? AtomicUpdateSpec.Form.COUNT : AtomicUpdateSpec.Form.DOCUMENT;

        if (ann != null) {
            spec.validate(where, form, paramNames, entityFields);
        } else {
            spec.validateDerived(where, form, paramNames, entityFields);
        }

        String encoded = spec.encode();

        String[] paramTypeNames = new String[method.parametersCount()];

        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }

        try (MethodCreator mc = cc.getMethodCreator(MethodDescriptor.ofMethod(cc.getClassName(), method.name(), toDescriptorName(returnType), paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));

            for (int i = 0; i < method.parametersCount(); i++) {
                ResultHandle param = mc.getMethodParam(i);
                Type paramType = method.parameterType(i);

                if (paramType.kind() == Type.Kind.PRIMITIVE) {
                    param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                }

                mc.writeArrayValue(argsArray, i, param);
            }

            String bridge = returnsBoolean ? "executeAtomicBoolean" : returnsInt ? "executeAtomicInt" : countForm ? "executeAtomicCount" : returnsOptional ? "executeAtomicOptional" : "executeAtomicDocument";
            Class<?> bridgeReturn = returnsBoolean ? boolean.class : returnsInt ? int.class : countForm ? long.class : returnsOptional ? java.util.Optional.class : Object.class;
            ResultHandle result = mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(JdqlMethodBridge.class, bridge, bridgeReturn, AbstractMorphiumRepository.class, String.class, Object[].class),
                    repository(mc, entityClassName), mc.load(encoded), argsArray);

            if (returnsVoid) {
                mc.returnVoid();
            } else {
                mc.returnValue(result);
            }
        }

        log.infof("Generated @AtomicUpdate method: %s (%s form)", where, countForm ? "count" : "find-and-modify");
    }

    /** the assignments of one attribute of {@code @AtomicUpdate} as {@code field=:param} / {@code field=literal}; {@link AtomicUpdateSpec#validate} checks them */
    private List<String> atomicAssignments(AnnotationInstance ann, String attribute, String where) {
        List<String> result = new ArrayList<>();

        if (ann.value(attribute) == null) {
            return result;
        }

        for (AnnotationInstance assign : ann.value(attribute).asNestedArray()) {
            String param = assign.value("param") != null ? assign.value("param").asString() : "";
            String value = assign.value("value") != null ? assign.value("value").asString() : "";

            try {
                result.add(AtomicUpdateSpec.assignment(assign.value("field").asString(), param, value));
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("@AtomicUpdate on " + where + ": " + attribute + ": " + e.getMessage(), e);
            }
        }

        return result;
    }

    /**
     * Generates a {@code @Query("DELETE FROM Entity [WHERE ...]")} (MOR-017) or {@code @Query("UPDATE Entity SET ... [WHERE ...]")} (MOR-018) method:
     * one server-side command through {@link JdqlMethodBridge#executeJdqlDelete} or {@link JdqlMethodBridge#executeJdqlUpdate}. The return type is
     * {@code void}, {@code int} or {@code long} (the number of deleted or matched documents, as Jakarta Data prescribes for {@code @Query} update and delete
     * statements); anything else, a special parameter (Sort, Order, PageRequest, Limit), an entity name that is not the one of the repository and, for an
     * UPDATE, a SET item that cannot be one update command fail the build.
     */
    private void generateJdqlWriteMethod(ClassCreator cc, MethodInfo method, String entityClassName, String jdql, boolean update) {
        String statementKind = update ? "UPDATE" : "DELETE";
        String where = method.declaringClass().name() + "." + method.name();
        Type returnType = method.returnType();
        boolean returnsVoid = returnType.kind() == Type.Kind.VOID;
        boolean returnsInt = returnType.kind() == Type.Kind.PRIMITIVE && returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.INT;
        boolean returnsLong = returnType.kind() == Type.Kind.PRIMITIVE && returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.LONG;
        boolean returnsBoolean = returnType.kind() == Type.Kind.PRIMITIVE && returnType.asPrimitiveType().primitive() == PrimitiveType.Primitive.BOOLEAN;

        if (!returnsVoid && !returnsInt && !returnsLong && !returnsBoolean) {
            throw new IllegalStateException("@Query on " + where + ": a " + statementKind + " statement returns void, int, long (the number of "
                    + (update ? "matched" : "deleted") + " documents) or boolean (at least one), not " + returnType + ": \"" + jdql + "\"");
        }

        String entityName;
        String whereClause;

        if (update) {
            JdqlUpdate.Statement statement;

            try {
                statement = JdqlUpdate.parse(jdql);
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("@Query on " + where + ": " + e.getMessage(), e);
            }

            entityName = statement.entityName();
            whereClause = statement.where();
        } else {
            entityName = JdqlDelete.entityName(jdql);
            whereClause = JdqlDelete.whereClause(jdql);
        }

        String simpleName = entityClassName.substring(Math.max(entityClassName.lastIndexOf('.'), entityClassName.lastIndexOf('$')) + 1);

        if (entityName != null && !entityName.equals(simpleName)) {
            throw new IllegalStateException("@Query on " + where + (update ? " updates " : " deletes from ") + entityName + ", but the repository is for " + simpleName + ": \"" + jdql + "\"");
        }

        if (whereClause.toUpperCase(java.util.Locale.ROOT).matches(".*\\b(ORDER BY|GROUP BY|HAVING)\\b.*")) {
            throw new IllegalStateException("@Query on " + where + ": a " + statementKind + " statement has no ORDER BY, GROUP BY or HAVING: \"" + jdql + "\"");
        }

        try {
            String operandProblem = JdqlOperands.check(whereClause);

            if (operandProblem != null) {
                throw new IllegalStateException("@Query on " + where + ": the " + statementKind + " statement is not valid JDQL: " + operandProblem + ": \"" + jdql + "\"");
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("@Query on " + where + ": the " + statementKind + " statement is not valid JDQL: " + e.getMessage(), e);
        }

        StringBuilder paramMapSpec = new StringBuilder();
        List<MethodParameterInfo> params = method.parameters();

        for (int i = 0; i < method.parametersCount(); i++) {
            DotName paramTypeName = method.parameterType(i).name();

            if (isSortParameter(method.parameterType(i)) || paramTypeName.equals(ORDER_TYPE) || paramTypeName.equals(PAGE_REQUEST_TYPE) || paramTypeName.equals(LIMIT_TYPE)) {
                throw new IllegalStateException("@Query on " + where + ": a " + statementKind + " statement takes no Sort, Order, PageRequest or Limit parameter");
            }

            AnnotationInstance paramAnn = params.get(i).annotation(PARAM_ANNOTATION);
            String paramName = paramAnn != null ? paramAnn.value().asString() : params.get(i).name();

            if (paramName != null) {
                if (paramMapSpec.length() > 0) {
                    paramMapSpec.append(",");
                }

                paramMapSpec.append(paramName).append(":").append(i);
            }
        }

        String[] paramTypeNames = new String[method.parametersCount()];

        for (int i = 0; i < method.parametersCount(); i++) {
            paramTypeNames[i] = toDescriptorName(method.parameterType(i));
        }

        try (MethodCreator mc = cc.getMethodCreator(MethodDescriptor.ofMethod(cc.getClassName(), method.name(), toDescriptorName(returnType), paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle argsArray = mc.newArray(Object.class, mc.load(method.parametersCount()));

            for (int i = 0; i < method.parametersCount(); i++) {
                ResultHandle param = mc.getMethodParam(i);
                Type paramType = method.parameterType(i);

                if (paramType.kind() == Type.Kind.PRIMITIVE) {
                    param = boxPrimitive(mc, param, paramType.asPrimitiveType());
                }

                mc.writeArrayValue(argsArray, i, param);
            }

            ResultHandle count = mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(JdqlMethodBridge.class, update ? "executeJdqlUpdate" : "executeJdqlDelete", long.class,
                            AbstractMorphiumRepository.class, String.class, String.class, Object[].class),
                    repository(mc, entityClassName), mc.load(jdql), mc.load(paramMapSpec.toString()), argsArray);

            if (returnsVoid) {
                mc.returnVoid();
            } else if (returnsInt) {
                mc.returnValue(mc.invokeStaticMethod(MethodDescriptor.ofMethod(Math.class, "toIntExact", int.class, long.class), count));
            } else if (returnsBoolean) {
                mc.returnValue(mc.invokeStaticMethod(MethodDescriptor.ofMethod(JdqlMethodBridge.class, "atLeastOne", boolean.class, long.class), count));
            } else {
                mc.returnValue(count);
            }
        }

        log.infof("Generated @Query %s method: %s → JDQL: %s", statementKind, where, jdql);
    }

    /**
     * Validates that a {@code @Query} annotation value uses JDQL syntax with named parameters
     * ({@code :paramName}) or ordinal parameters ({@code ?1}), not MongoDB JSON syntax, and not both styles in one query.
     *
     * @throws IllegalStateException if the query uses unsupported syntax
     */
    private void validateJdqlSyntax(String jdql, MethodInfo method) {
        if (jdql == null || jdql.isBlank()) {
            return;
        }
        String trimmed = jdql.trim();
        // Detect MongoDB JSON syntax: starts with { or contains $-operators
        if (trimmed.startsWith("{")) {
            throw new IllegalStateException(
                    "@Query on " + method.declaringClass().name() + "." + method.name()
                    + " uses MongoDB JSON syntax: \"" + jdql + "\". "
                    + "Jakarta Data @Query requires JDQL syntax with named parameters (:paramName). "
                    + "Example: @Query(\"WHERE field = :param AND other >= :min\")");
        }
        // Ordinal parameters (?1, ?2, ...) are supported (MOR-024), but not together with named ones
        if (JdqlOrdinalParameters.mixesStyles(jdql)) {
            throw new IllegalStateException(
                    "@Query on " + method.declaringClass().name() + "." + method.name()
                    + " mixes named (:param) and ordinal (?1) parameters: \"" + jdql + "\". Use one style.");
        }
        int highest = JdqlOrdinalParameters.highest(jdql);
        if (highest > 0) {
            int queryParams = 0;
            for (int i = 0; i < method.parametersCount(); i++) {
                DotName type = method.parameterType(i).name();
                if (!isSortParameter(method.parameterType(i)) && !type.equals(ORDER_TYPE) && !type.equals(PAGE_REQUEST_TYPE) && !type.equals(LIMIT_TYPE)) {
                    queryParams++;
                }
            }
            if (highest > queryParams) {
                throw new IllegalStateException(
                        "@Query on " + method.declaringClass().name() + "." + method.name()
                        + " uses ?" + highest + " but the method has only " + queryParams
                        + " query parameter(s) (Sort, Order, PageRequest and Limit are not counted): \"" + jdql + "\"");
            }
        }
    }

    // -----------------------------------------------------------------
    // Type resolution helpers
    // -----------------------------------------------------------------

    private record TypeParameters(DotName entityType, DotName idType) {}

    /** the methods of the interface and of its custom super-interfaces */
    private Collection<MethodInfo> allMethods(ClassInfo repoInterface, IndexView index) {
        Map<String, MethodInfo> methodsBySignature = new LinkedHashMap<>();

        for (MethodInfo m : repoInterface.methods()) {
            methodsBySignature.put(methodSignatureKey(m), m);
        }

        Set<String> visitedInterfaces = new HashSet<>();
        visitedInterfaces.add(repoInterface.name().toString());
        collectInheritedCustomInterfaceMethods(repoInterface, index, visitedInterfaces, methodsBySignature);
        return methodsBySignature.values();
    }

    /** MOR-077: entity and id type of a repository without type arguments, from its methods; null if no method names an entity */
    private TypeParameters resolveFromMethods(ClassInfo repoClass, IndexView index) {
        Collection<MethodInfo> methods = allMethods(repoClass, index);
        DotName entity = JandexEntities.primaryFromLifecycle(methods, index);

        if (entity == null) {
            entity = JandexEntities.known(methods, null, index).values().stream().findFirst().map(DotName::createSimple).orElse(null);
        }

        if (entity == null) {
            return null;
        }

        ClassInfo entityInfo = index.getClassByName(entity);
        String idField = entityInfo == null ? null : findIdField(entityInfo, index);
        DotName idType = DotName.createSimple("java.lang.Object");

        for (ClassInfo c = entityInfo; c != null && idField != null; c = c.superName() == null ? null : index.getClassByName(c.superName())) {
            FieldInfo f = c.field(idField);

            if (f != null) {
                idType = f.type().name();
                break;
            }
        }

        return new TypeParameters(entity, idType);
    }

    private TypeParameters resolveEntityAndIdTypes(ClassInfo repoClass, IndexView index) {
        for (Type superInterface : repoClass.interfaceTypes()) {
            TypeParameters result = resolveFromType(superInterface, index);
            if (result != null) return result;
        }
        return null;
    }

    private TypeParameters resolveFromType(Type type, IndexView index) {
        if (type.kind() == Type.Kind.PARAMETERIZED_TYPE) {
            ParameterizedType pt = type.asParameterizedType();
            DotName name = pt.name();
            if (name.equals(BASIC_REPOSITORY) || name.equals(CRUD_REPOSITORY)
                    || name.equals(DATA_REPOSITORY) || name.equals(MORPHIUM_REPOSITORY)) {
                if (pt.arguments().size() >= 2) {
                    DotName entityType = pt.arguments().get(0).name();
                    DotName idType = pt.arguments().get(1).name();
                    return new TypeParameters(entityType, idType);
                }
            }
            ClassInfo ci = index.getClassByName(name);
            if (ci != null) {
                for (Type si : ci.interfaceTypes()) {
                    TypeParameters result = resolveFromType(
                            resolveTypeArgs(si, ci.typeParameters(), pt.arguments()), index);
                    if (result != null) return result;
                }
            }
        } else if (type.kind() == Type.Kind.CLASS) {
            ClassInfo ci = index.getClassByName(type.name());
            if (ci != null) {
                for (Type si : ci.interfaceTypes()) {
                    TypeParameters result = resolveFromType(si, index);
                    if (result != null) return result;
                }
            }
        }
        return null;
    }

    private Type resolveTypeArgs(Type type, List<TypeVariable> typeParams, List<Type> actualArgs) {
        if (type.kind() == Type.Kind.TYPE_VARIABLE) {
            String varName = type.asTypeVariable().identifier();
            for (int i = 0; i < typeParams.size(); i++) {
                if (typeParams.get(i).identifier().equals(varName) && i < actualArgs.size()) {
                    return actualArgs.get(i);
                }
            }
        } else if (type.kind() == Type.Kind.PARAMETERIZED_TYPE) {
            ParameterizedType pt = type.asParameterizedType();
            List<Type> resolvedArgs = new ArrayList<>();
            boolean changed = false;
            for (Type arg : pt.arguments()) {
                Type resolved = resolveTypeArgs(arg, typeParams, actualArgs);
                resolvedArgs.add(resolved);
                if (resolved != arg) changed = true;
            }
            if (changed) {
                return ParameterizedType.create(pt.name(), resolvedArgs.toArray(new Type[0]), null);
            }
        }
        return type;
    }

    private String findIdField(ClassInfo entityClass, IndexView index) {
        ClassInfo current = entityClass;
        while (current != null) {
            for (FieldInfo field : current.fields()) {
                if (field.hasAnnotation(ID_ANNOTATION)) {
                    return field.name();
                }
            }
            DotName superName = current.superName();
            if (superName == null || superName.toString().equals("java.lang.Object")) break;
            current = index.getClassByName(superName);
        }
        return null;
    }

    private boolean implementsInterface(ClassInfo classInfo, DotName interfaceName, IndexView index) {
        if (classInfo == null) return false;
        for (Type si : classInfo.interfaceTypes()) {
            DotName name = si.name();
            if (name.equals(interfaceName)) return true;
            ClassInfo siClass = index.getClassByName(name);
            if (siClass != null && implementsInterface(siClass, interfaceName, index)) return true;
        }
        return false;
    }

    private static JandexProperties properties(IndexView index, String entityClassName) {
        return new JandexProperties(index, index.getClassByName(DotName.createSimple(entityClassName)));
    }

    private static AtomicUpdateSpec derivedUpdate(MethodInfo method, String paramMapSpec, boolean countForm, JandexProperties properties) {
        try {
            return DerivedUpdate.deriveWith(method.name(), paramMapSpec, countForm, properties::resolveUpdateCondition, properties::resolveValue);
        } catch (IllegalStateException e) {
            throw new IllegalStateException(method.declaringClass().name() + "." + e.getMessage(), e);
        }
    }

    private Set<String> collectEntityFields(ClassInfo entityClass, IndexView index) {
        Set<String> fields = new LinkedHashSet<>();
        ClassInfo current = entityClass;
        while (current != null) {
            for (FieldInfo field : current.fields()) {
                if (JandexProperties.isPersistent(field)) {
                    fields.add(field.name());
                }
            }
            DotName superName = current.superName();
            if (superName == null || superName.toString().equals("java.lang.Object")) break;
            current = index.getClassByName(superName);
        }
        return fields;
    }

    // -- Return type analysis --

    /**
     * True if {@code paramType} is the Jakarta Data entity-lifecycle shape for the given
     * entity: the entity class itself, an array of it, or a List/Collection/Iterable
     * parameterized with it (jakarta.data-api 1.0.1, {@code @Delete} javadoc). Used to keep
     * such parameters out of the @By-condition parameter-name fallback in
     * {@link #generateDeleteAnnotatedMethod}.
     */
    private boolean isEntityParameter(Type paramType, String entityClassName) {
        if (paramType == null) return false;
        if (paramType.kind() == Type.Kind.ARRAY) {
            Type component = paramType.asArrayType().component();
            return component.name().toString().equals(entityClassName);
        }
        if (paramType.kind() == Type.Kind.PARAMETERIZED_TYPE) {
            String rawName = paramType.name().toString();
            if (rawName.equals("java.util.List")
                    || rawName.equals("java.util.Collection")
                    || rawName.equals("java.lang.Iterable")) {
                List<Type> args = paramType.asParameterizedType().arguments();
                return !args.isEmpty() && args.get(0).name().toString().equals(entityClassName);
            }
            return false;
        }
        return paramType.name().toString().equals(entityClassName);
    }

    /** a parameter that sorts or pages and is no condition */
    private boolean isSpecialParameter(Type type) {
        return isSortParameter(type) || type.name().equals(ORDER_TYPE) || type.name().equals(PAGE_REQUEST_TYPE) || type.name().equals(LIMIT_TYPE);
    }

    private static IllegalStateException namelessParameter(String annotation, MethodInfo method, int index) {
        return new IllegalStateException("Unsupported " + annotation + " method " + method.declaringClass().name() + "." + method.name() + "() -- parameter " + index
                + " has no @By and no name, so the condition would be left out: annotate it with @By or compile with -parameters");
    }

    /** a warning only: the index knows neither {@code @Property} nor {@code @Aliases} nor translated names, which work at run time */
    private void warnIfUnknownProperty(MethodInfo method, int index, String name, String entityClassName, JandexProperties properties) {
        if (name.equalsIgnoreCase("id(this)")) {
            return;
        }

        boolean known;

        try {
            String path = properties.resolveValue(name);
            // names written together are no path for a parameter
            known = path.indexOf('.') < 0 || name.indexOf('.') >= 0 || name.indexOf('_') >= 0;
        } catch (IllegalArgumentException e) {
            known = false;
        }

        if (!known) {
            log.warnf("@By(\"%s\") on method %s.%s param %s - property not found on entity %s. Will use as-is (may be resolved at runtime via @Property).",
                    name, method.declaringClass().name(), method.name(), index, entityClassName);
        }
    }

    /** a {@code Sort} parameter, or a {@code Sort...} varargs parameter */
    private boolean isSortParameter(Type type) {
        return type.name().equals(SORT_TYPE)
                || (type.kind() == Type.Kind.ARRAY && type.asArrayType().component().name().equals(SORT_TYPE));
    }

    /**
     * The class of one result of a method: the type argument of a List, Stream, Optional, Page, CursoredPage or CompletionStage, the component of an array, or the type
     * itself. Null for the entity itself, for primitives and for a type that cannot be told.
     */
    private static String resultElementClass(Type returnType, String entityClassName) {
        Type type = returnType;

        for (int depth = 0; depth < 3 && type != null; depth++) {
            if (type.kind() == Type.Kind.PARAMETERIZED_TYPE) {
                if (type.asParameterizedType().arguments().size() != 1) {
                    return null;
                }

                type = type.asParameterizedType().arguments().get(0);
            } else if (type.kind() == Type.Kind.ARRAY) {
                type = type.asArrayType().constituent();
            } else if (type.kind() == Type.Kind.CLASS) {
                String name = type.name().toString();
                return name.equals(entityClassName) ? null : name;
            } else {
                return null;
            }
        }

        return null;
    }

    private boolean isList(Type type) {
        // an array of the entity is answered like a List and converted at the end (MOR-080)
        return type.name().toString().equals("java.util.List") || type.kind() == Type.Kind.ARRAY;
    }

    /** the repository for the entity that a method works on: this one if it is the entity of the repository, otherwise a repository for the other entity (MOR-077) */
    private ResultHandle repository(MethodCreator mc, String entityClassName) {
        return mc.invokeVirtualMethod(MethodDescriptor.ofMethod(AbstractMorphiumRepository.class, "forEntity", AbstractMorphiumRepository.class, Class.class), mc.getThis(),
                mc.loadClass(entityClassName));
    }

    /**
     * Generates a lifecycle method: {@code @Insert}, {@code @Save}, {@code @Update}, or a {@code @Delete} that takes entities, under any name. The parameter is one entity, a list or collection,
     * or an array or varargs; the result is nothing, the entity, a list or an array, or a boolean, int or long. {@link LifecycleBridge} does the work.
     */
    private void generateLifecycleMethod(ClassCreator cc, MethodInfo method) {
        String where = method.declaringClass().name() + "." + method.name();

        if (method.parametersCount() != 1) {
            throw new IllegalStateException("Unsupported repository method " + where + "() -- a lifecycle method takes one parameter: an entity, entities or an array");
        }

        String kind = JandexEntities.lifecycleKind(method);
        Type returnType = method.returnType();
        Type parameter = method.parameterType(0);
        boolean many = parameter.kind() == Type.Kind.ARRAY || isList(parameter) || parameter.name().toString().equals("java.util.Collection") || parameter.name().toString().equals("java.util.Set");
        String shape = switch (returnType.kind()) {
            case VOID -> "VOID";
            case ARRAY -> "ARRAY";
            case PRIMITIVE -> switch (returnType.asPrimitiveType().primitive()) {
                case BOOLEAN -> "BOOLEAN";
                case INT -> "INT";
                case LONG -> "LONG";
                default -> throw new IllegalStateException("Unsupported repository method " + where + "() -- a lifecycle method cannot return " + returnType);
            };
            default -> isList(returnType) || returnType.name().toString().equals("java.util.Collection") ? "LIST"
                    : returnType.name().toString().equals("java.lang.Boolean") ? "BOOLEAN"
                    : returnType.name().toString().equals("java.lang.Integer") ? "INT"
                    : returnType.name().toString().equals("java.lang.Long") ? "LONG" : "ENTITY";
        };

        DotName parameterElement = JandexEntities.element(parameter);

        if (shape.equals("ENTITY") && (many || returnType.kind() != Type.Kind.CLASS || !returnType.name().equals(parameterElement))) {
            throw new IllegalStateException("Unsupported repository method " + where + "() -- a lifecycle method returns nothing, the entity (for one entity), a list or array of entities, or a boolean, "
                    + "int or long; not " + returnType + (many ? " for several entities" : ""));
        }

        String[] paramTypeNames = new String[] {toDescriptorName(parameter)};

        try (MethodCreator mc = cc.getMethodCreator(MethodDescriptor.ofMethod(cc.getClassName(), method.name(), toDescriptorName(returnType), paramTypeNames))) {
            mc.setModifiers(Modifier.PUBLIC);
            ResultHandle result = mc.invokeStaticMethod(
                    MethodDescriptor.ofMethod(LifecycleBridge.class, "execute", Object.class, AbstractMorphiumRepository.class, String.class, Object.class, String.class),
                    mc.getThis(), mc.load(kind), mc.getMethodParam(0), mc.load(shape));

            if (returnType.kind() == Type.Kind.VOID) {
                mc.returnVoid();
            } else {
                if (returnType.kind() == Type.Kind.PRIMITIVE) {
                    result = unboxPrimitive(mc, result, returnType.asPrimitiveType());
                }

                mc.returnValue(adaptArrayResult(mc, result, returnType));
            }
        }

        log.infof("Generated @%s method: %s", kind.charAt(0) + kind.substring(1).toLowerCase(Locale.ROOT), where);
    }

    /** {@code ResultShapes.toArray} for a method that returns an array; the result unchanged for every other return type */
    private ResultHandle adaptArrayResult(MethodCreator mc, ResultHandle result, Type returnType) {
        if (returnType.kind() != Type.Kind.ARRAY) {
            return result;
        }

        Type componentType = returnType.asArrayType().component();
        // Class.forName cannot load "int", so a primitive component is loaded by its class constant
        ResultHandle componentClass = componentType.kind() == Type.Kind.PRIMITIVE
                ? mc.loadClass(switch (componentType.asPrimitiveType().primitive()) {
                    case BOOLEAN -> boolean.class;
                    case BYTE -> byte.class;
                    case SHORT -> short.class;
                    case INT -> int.class;
                    case LONG -> long.class;
                    case FLOAT -> float.class;
                    case DOUBLE -> double.class;
                    case CHAR -> char.class;
                })
                : mc.loadClass(componentType.name().toString());
        ResultHandle array = mc.invokeStaticMethod(MethodDescriptor.ofMethod(ResultShapes.class, "toArray", Object.class, Object.class, Class.class), result, componentClass);
        return mc.checkCast(array, toDescriptorName(returnType));
    }

    private boolean isStream(Type type) {
        return type.name().toString().equals("java.util.stream.Stream");
    }

    private boolean isOptional(Type type) {
        return type.name().toString().equals("java.util.Optional");
    }

    private boolean isCompletionStage(Type type) {
        return type.name().equals(COMPLETION_STAGE_TYPE);
    }

    /**
     * If the type is {@code CompletionStage<X>}, returns the inner type X.
     * Otherwise returns null.
     */
    private Type unwrapCompletionStage(Type type) {
        if (!isCompletionStage(type)) return null;
        if (type.kind() == Type.Kind.PARAMETERIZED_TYPE) {
            return type.asParameterizedType().arguments().get(0);
        }
        return null;
    }

    // -- Generic signature builder --

    private String buildGenericSignature(String superClass, String interfaceName,
                                         String entityClass, String idClass) {
        String entityDesc = "L" + entityClass.replace('.', '/') + ";";
        String idDesc = "L" + idClass.replace('.', '/') + ";";
        String superDesc = "L" + superClass.replace('.', '/') + "<" + entityDesc + idDesc + ">;";
        String ifaceDesc = "L" + interfaceName.replace('.', '/') + ";";
        return superDesc + ifaceDesc;
    }
}
