/*
 * Copyright 2022-2026 Crown Copyright
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package sleeper.systemtest.dsl.steps;

import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Checks the bytecode of the system test DSL for how its methods are declared as Allure steps. Finds public DSL
 * methods that are not recorded as a step or may record more than one, and steps that call other steps without being
 * marked as composite.
 */
public class DslStepConvention {

    private static final String STEP_DESCRIPTOR = "Lio/qameta/allure/Step;";
    private static final String COMPOSITE_STEP_DESCRIPTOR = "Lsleeper/systemtest/dsl/CompositeStep;";
    private static final Pattern ANONYMOUS_CLASS = Pattern.compile(".*\\$\\d+");
    private static final Set<String> OBJECT_METHODS = Set.of("toString", "equals", "hashCode");

    private final Map<String, ClassInfo> classByName = new HashMap<>();

    private DslStepConvention(Stream<byte[]> classFiles) {
        classFiles.map(ClassInfo::read).forEach(info -> classByName.put(info.name, info));
    }

    /**
     * Analyses the given class files. Calls between them are followed. Calls to anything else are ignored.
     *
     * @param  classFiles the contents of each class file
     * @return            the analysis
     */
    public static DslStepConvention analyse(Stream<byte[]> classFiles) {
        return new DslStepConvention(classFiles);
    }

    /**
     * Analyses the given classes, reading their class files from the classpath. This gives the bytecode as compiled,
     * before any load-time weaving.
     *
     * @param  classes the classes
     * @return         the analysis
     */
    public static DslStepConvention analyseClasses(Collection<Class<?>> classes) {
        return analyse(classes.stream().map(DslStepConvention::readClassFile));
    }

    /**
     * Finds public methods of DSL classes that are not recorded as a step.
     *
     * @return the methods, described for a reader
     */
    public List<String> findMissingSteps() {
        return classByName.values().stream()
                .filter(ClassInfo::isDslClass)
                .flatMap(info -> info.methods.values().stream())
                .filter(this::isMissingStep)
                .map(MethodInfo::describe)
                .sorted()
                .toList();
    }

    /**
     * Finds public methods of DSL classes that are not themselves a step, and call a step without only delegating to
     * it. These may record more than one step, e.g. by calling more than one step, calling a step in a loop, or calling
     * it through a helper or lambda.
     *
     * @return the methods, described for a reader
     */
    public List<String> findMultipleSteps() {
        return classByName.values().stream()
                .filter(ClassInfo::isDslClass)
                .flatMap(info -> info.methods.values().stream())
                .filter(method -> method.isPublicInstanceMethod() && !method.step && !returnsOtherDsl(method))
                .filter(method -> !findReachableSteps(method).isEmpty() && !onlyDelegatesToOneStep(method))
                .map(MethodInfo::describe)
                .sorted()
                .toList();
    }

    /**
     * Finds steps that reach other steps through the call graph, and are not marked as a composite step.
     *
     * @return the nested steps, described for a reader
     */
    public List<String> findUnintendedNesting() {
        return classByName.values().stream()
                .flatMap(info -> info.methods.values().stream())
                .filter(method -> method.step && !method.compositeStep)
                .flatMap(method -> findReachableSteps(method).stream()
                        .map(nested -> method.describe() + " calls step " + nested.describe()))
                .sorted()
                .toList();
    }

    /**
     * Finds step names shared by different methods, including overloads of the same method.
     *
     * @return the shared step names and the methods that use them, described for a reader
     */
    public List<String> findDuplicateStepNames() {
        Map<String, Set<String>> methodsByStepName = new TreeMap<>();
        classByName.values().stream()
                .flatMap(info -> info.methods.values().stream())
                .filter(method -> method.stepName != null)
                .forEach(method -> methodsByStepName
                        .computeIfAbsent(method.stepName, name -> new TreeSet<>())
                        .add(method.describe()));
        return methodsByStepName.entrySet().stream()
                .filter(entry -> entry.getValue().size() > 1)
                .map(entry -> "\"" + entry.getKey() + "\" is used by " + String.join(", ", entry.getValue()))
                .toList();
    }

    /**
     * Builds a message describing every way the DSL breaks the convention for recording steps, explaining the
     * convention.
     *
     * @return the message, or an empty string if the convention is followed
     */
    public String describeViolations() {
        List<String> missingSteps = findMissingSteps();
        List<String> nesting = findUnintendedNesting();
        List<String> multipleSteps = findMultipleSteps();
        List<String> duplicateNames = findDuplicateStepNames();
        if (missingSteps.isEmpty() && multipleSteps.isEmpty() && nesting.isEmpty() && duplicateNames.isEmpty()) {
            return "";
        }
        StringBuilder message = new StringBuilder();
        message.append("""
                Calls to the system test DSL are recorded as Allure steps, so that a report of a test shows each \
                DSL call the test made. Each call should record exactly one step. \
                A DSL class is a class whose name ends in Dsl.

                - Every public DSL method needs Allure's @Step annotation, with a readable name template that fills \
                in its arguments, e.g. @Step("Wait for {expectedTasks} compaction task(s) to start"). \
                The exception is a method that only returns another sub-DSL, such as compaction() on SleeperDsl.
                - A step that calls another step shows it as a nested step. This is followed through private \
                helpers and lambdas. If that's intended because the parts are worth seeing, mark the caller \
                @CompositeStep (sleeper.systemtest.dsl.CompositeStep). Otherwise remove @Step from the method that \
                only delegates, or move the shared code into a method without @Step.
                - Each step name says what the step does without the context of the test around it, so different \
                methods can't share a step name. This includes overloads of the same method, so a step name \
                should say how its overload differs, e.g. @Step("Wait for compaction jobs to finish, with custom \
                polling") on an overload that takes a PollWithRetries.
                - An overload that only supplies defaults may instead leave @Step off, and delegate to another \
                overload which has @Step. Each call then still records one step. It must call that step exactly once, \
                directly, without branches or loops, and must not reach any other step.
                """);
        if (!missingSteps.isEmpty()) {
            message.append("\nPublic DSL methods missing @Step:\n");
            missingSteps.forEach(method -> message.append("- ").append(method).append('\n'));
        }
        if (!multipleSteps.isEmpty()) {
            message.append("\nPublic DSL methods without @Step that do more than delegate to one step:\n");
            multipleSteps.forEach(method -> message.append("- ").append(method).append('\n'));
        }
        if (!nesting.isEmpty()) {
            message.append("\nSteps calling other steps, without @CompositeStep:\n");
            nesting.forEach(method -> message.append("- ").append(method).append('\n'));
        }
        if (!duplicateNames.isEmpty()) {
            message.append("\nStep names shared by different methods:\n");
            duplicateNames.forEach(name -> message.append("- ").append(name).append('\n'));
        }
        return message.toString();
    }

    private boolean isMissingStep(MethodInfo method) {
        return method.isPublicInstanceMethod()
                && !method.step
                && !OBJECT_METHODS.contains(method.name)
                && !returnsOtherDsl(method)
                && findReachableSteps(method).isEmpty();
    }

    /**
     * Checks whether a method only delegates to one step. It must have no branches or loops, call one step directly
     * exactly once, and call nothing else that reaches a step.
     *
     * @param  method the method
     * @return        true if the method only delegates to one step
     */
    private boolean onlyDelegatesToOneStep(MethodInfo method) {
        if (method.jumps) {
            return false;
        }
        int stepCalls = 0;
        for (CallSite site : method.calls) {
            for (MethodInfo callee : callees(site)) {
                if (callee.step && !site.deferred()) {
                    stepCalls++;
                } else if (callee.step || !findReachableSteps(callee).isEmpty()) {
                    return false;
                }
            }
        }
        return stepCalls == 1;
    }

    private boolean returnsOtherDsl(MethodInfo method) {
        Type returnType = Type.getReturnType(method.descriptor);
        if (returnType.getSort() != Type.OBJECT) {
            return false;
        }
        String returnClass = returnType.getInternalName();
        return !returnClass.equals(method.owner) && isDslClassName(returnClass);
    }

    private Set<MethodInfo> findReachableSteps(MethodInfo start) {
        Set<MethodInfo> steps = new LinkedHashSet<>();
        Set<MethodInfo> visited = new HashSet<>();
        List<MethodInfo> toVisit = new ArrayList<>(callees(start));
        while (!toVisit.isEmpty()) {
            MethodInfo method = toVisit.remove(toVisit.size() - 1);
            if (!visited.add(method)) {
                continue;
            }
            if (method.step) {
                steps.add(method);
            } else {
                toVisit.addAll(callees(method));
            }
        }
        return steps;
    }

    private List<MethodInfo> callees(MethodInfo method) {
        return method.calls.stream()
                .flatMap(site -> callees(site).stream())
                .toList();
    }

    private List<MethodInfo> callees(CallSite site) {
        MethodRef call = site.method();
        List<MethodInfo> callees = new ArrayList<>();
        MethodInfo callee = resolve(call);
        if (callee != null) {
            callees.add(callee);
        }
        if (isAnonymousClassConstructor(call)) {
            ClassInfo anonymous = classByName.get(call.owner);
            if (anonymous != null) {
                callees.addAll(anonymous.methods.values());
            }
        }
        return callees;
    }

    private static boolean isAnonymousClassConstructor(MethodRef call) {
        return call.name.equals("<init>") && ANONYMOUS_CLASS.matcher(call.owner).matches();
    }

    private MethodInfo resolve(MethodRef call) {
        ClassInfo info = classByName.get(call.owner);
        while (info != null) {
            MethodInfo method = info.methods.get(call.name + call.descriptor);
            if (method != null) {
                return method;
            }
            info = classByName.get(info.superName);
        }
        return null;
    }

    private static boolean isDslClassName(String internalName) {
        String simpleName = internalName.substring(Math.max(internalName.lastIndexOf('/'), internalName.lastIndexOf('$')) + 1);
        return simpleName.endsWith("Dsl");
    }

    private static byte[] readClassFile(Class<?> type) {
        String resource = "/" + type.getName().replace('.', '/') + ".class";
        try (InputStream stream = type.getResourceAsStream(resource)) {
            return Objects.requireNonNull(stream, "Class file not found: " + resource).readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * A reference to a method, as found in an instruction that calls it.
     *
     * @param owner      the internal name of the class the call is made against
     * @param name       the method name
     * @param descriptor the method descriptor
     */
    private record MethodRef(String owner, String name, String descriptor) {
    }

    /**
     * A place in a method's code that calls another method, or creates a lambda, method reference or anonymous class
     * that may call it.
     *
     * @param method the method called
     * @param lambda true if the call is made through a lambda or method reference
     */
    private record CallSite(MethodRef method, boolean lambda) {

        /**
         * Checks whether the call is made later, any number of times, through a lambda, method reference or
         * anonymous class.
         *
         * @return true if the call is deferred
         */
        boolean deferred() {
            return lambda || isAnonymousClassConstructor(method);
        }
    }

    /**
     * What we read about a class.
     */
    private static class ClassInfo {
        private String name;
        private String superName;
        private int access;
        private final Map<String, MethodInfo> methods = new HashMap<>();

        static ClassInfo read(byte[] classFile) {
            ClassInfo info = new ClassInfo();
            new ClassReader(classFile).accept(info.new Reader(), ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
            return info;
        }

        boolean isDslClass() {
            return (access & (Opcodes.ACC_INTERFACE | Opcodes.ACC_ANNOTATION)) == 0 && isDslClassName(name);
        }

        /**
         * Reads a class file.
         */
        private class Reader extends ClassVisitor {
            Reader() {
                super(Opcodes.ASM9);
            }

            @Override
            public void visit(int version, int classAccess, String className, String signature, String superClassName, String[] interfaces) {
                name = className;
                superName = superClassName;
                access = classAccess;
            }

            @Override
            public MethodVisitor visitMethod(int methodAccess, String methodName, String descriptor, String signature, String[] exceptions) {
                MethodInfo method = new MethodInfo(name, methodAccess, methodName, descriptor);
                methods.put(methodName + descriptor, method);
                return method.new Reader();
            }
        }
    }

    /**
     * What we read about a method.
     */
    private static class MethodInfo {
        private final String owner;
        private final int access;
        private final String name;
        private final String descriptor;
        private final List<CallSite> calls = new ArrayList<>();
        private boolean step;
        private String stepName;
        private boolean compositeStep;
        private boolean jumps;

        MethodInfo(String owner, int access, String name, String descriptor) {
            this.owner = owner;
            this.access = access;
            this.name = name;
            this.descriptor = descriptor;
        }

        boolean isPublicInstanceMethod() {
            return (access & Opcodes.ACC_PUBLIC) != 0
                    && (access & (Opcodes.ACC_STATIC | Opcodes.ACC_SYNTHETIC | Opcodes.ACC_BRIDGE | Opcodes.ACC_ABSTRACT)) == 0
                    && !"<init>".equals(name);
        }

        String describe() {
            return owner.replace('/', '.').replace('$', '.') + "." + name
                    + Stream.of(Type.getArgumentTypes(descriptor))
                            .map(DslStepConvention::simpleTypeName)
                            .collect(Collectors.joining(", ", "(", ")"));
        }

        /**
         * Reads the code and annotations of a method. A lambda or method reference counts as a call from the method
         * that creates it. Any jump instruction is noted, as the method may branch or loop.
         */
        private class Reader extends MethodVisitor {
            Reader() {
                super(Opcodes.ASM9);
            }

            @Override
            public AnnotationVisitor visitAnnotation(String annotationDescriptor, boolean visible) {
                if (STEP_DESCRIPTOR.equals(annotationDescriptor)) {
                    step = true;
                    return new StepNameReader();
                } else if (COMPOSITE_STEP_DESCRIPTOR.equals(annotationDescriptor)) {
                    compositeStep = true;
                }
                return null;
            }

            @Override
            public void visitMethodInsn(int opcode, String callOwner, String callName, String callDescriptor, boolean isInterface) {
                calls.add(new CallSite(new MethodRef(callOwner, callName, callDescriptor), false));
            }

            @Override
            public void visitJumpInsn(int opcode, Label label) {
                jumps = true;
            }

            @Override
            public void visitInvokeDynamicInsn(String callName, String callDescriptor, Handle bootstrap, Object... bootstrapArguments) {
                for (Object argument : bootstrapArguments) {
                    if (argument instanceof Handle handle) {
                        calls.add(new CallSite(new MethodRef(handle.getOwner(), handle.getName(), handle.getDesc()), true));
                    }
                }
            }
        }

        /**
         * Reads the name template from a step annotation.
         */
        private class StepNameReader extends AnnotationVisitor {
            StepNameReader() {
                super(Opcodes.ASM9);
            }

            @Override
            public void visit(String attribute, Object value) {
                if ("value".equals(attribute)) {
                    stepName = (String) value;
                }
            }
        }
    }

    private static String simpleTypeName(Type type) {
        String className = type.getClassName();
        return className.substring(Math.max(className.lastIndexOf('.'), className.lastIndexOf('$')) + 1);
    }
}
