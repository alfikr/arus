package dev.arus.compiler;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.ConstantDynamic;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.RecordComponentVisitor;
import org.objectweb.asm.Type;
import org.objectweb.asm.TypeReference;

/**
 * Every place a class file can name a class without a {@code CONSTANT_Class} entry is found. Each case writes a
 * class with ASM that names {@code x/<Case>} in exactly one such place, and checks the constant pool alone would have
 * missed it.
 */
class ClassReferencesTest {

    static ClassWriter cls() {
        ClassWriter w = new ClassWriter(0);
        w.visit(Opcodes.V17, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, "p/C", null, "java/lang/Object", null);
        return w;
    }

    static Set<String> refs(ClassWriter w) {
        w.visitEnd();
        return ClassReferences.of(w.toByteArray());
    }

    /** The CONSTANT_Class entries alone: what the check read before. */
    static Set<String> constantClasses(byte[] b) {
        org.objectweb.asm.ClassReader cr = new org.objectweb.asm.ClassReader(b);
        Set<String> out = new java.util.HashSet<>();
        char[] buf = new char[cr.getMaxStringLength()];
        for (int i = 1; i < cr.getItemCount(); i++) {
            int o = cr.getItem(i);
            if (o != 0 && cr.readByte(o - 1) == 7) out.add(cr.readUTF8(o, buf));
        }
        return out;
    }

    static void assertFound(ClassWriter w, String... names) {
        w.visitEnd();
        byte[] b = w.toByteArray();
        Set<String> r = ClassReferences.of(b);
        for (String n : names) {
            assertTrue(r.contains(n), n + " not in " + r);
            assertFalse(constantClasses(b).contains(n), n + " is a CONSTANT_Class; the case tests nothing");
        }
    }

    @Test
    void fieldAndMethodDescriptors() {
        ClassWriter w = cls();
        w.visitField(Opcodes.ACC_PRIVATE, "f", "[[Lx/FieldType;", null, null).visitEnd();
        MethodVisitor m = w.visitMethod(Opcodes.ACC_ABSTRACT | Opcodes.ACC_PUBLIC, "m", "(ILx/Param;[J)Lx/Return;", null, null);
        m.visitEnd();
        assertFound(w, "x/FieldType", "x/Param", "x/Return");
        assertFalse(refs(withPrimitivesOnly()).stream().anyMatch(s -> s.length() == 1), "primitives are not classes");
    }

    static ClassWriter withPrimitivesOnly() {
        ClassWriter w = cls();
        w.visitField(0, "i", "[I", null, null).visitEnd();
        return w;
    }

    @Test
    void genericSignatures() {
        ClassWriter w = new ClassWriter(0);
        w.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, "p/C", "<T:Lx/Bound;>Ljava/lang/Object;Lx/Iface<Lx/TypeArg;>;",
                "java/lang/Object", null);
        w.visitField(0, "f", "Ljava/util/List;", "Ljava/util/List<+Lx/Wildcard;>;", null).visitEnd();
        w.visitField(0, "g", "Lx/Outer$Inner;", "Lx/Outer<Lx/OuterArg;>.Inner<Lx/InnerArg;>;", null).visitEnd();
        w.visitMethod(Opcodes.ACC_ABSTRACT, "m", "()V", "<E:Ljava/lang/Exception;>()V^Lx/Thrown;", null).visitEnd();
        assertFound(w, "x/Bound", "x/Iface", "x/TypeArg", "x/Wildcard", "x/Outer", "x/OuterArg", "x/Outer$Inner",
                "x/InnerArg", "x/Thrown");
    }

    @Test
    void annotations() {
        ClassWriter w = cls();
        AnnotationVisitor a = w.visitAnnotation("Lx/Anno;", true);
        a.visitEnum("e", "Lx/Enum;", "A");
        a.visit("c", Type.getType("Lx/ClassValue;"));
        a.visitAnnotation("n", "Lx/Nested;").visitEnd();
        AnnotationVisitor arr = a.visitArray("arr");
        arr.visit(null, Type.getType("[Lx/InArray;"));
        arr.visitEnd();
        a.visitEnd();
        w.visitTypeAnnotation(TypeReference.newSuperTypeReference(-1).getValue(), null, "Lx/TypeAnno;", true).visitEnd();
        FieldVisitor f = w.visitField(0, "f", "I", null, null);
        f.visitAnnotation("Lx/FieldAnno;", false).visitEnd();
        f.visitEnd();
        MethodVisitor m = w.visitMethod(Opcodes.ACC_ABSTRACT, "m", "(I)V", null, null);
        m.visitParameterAnnotation(0, "Lx/ParamAnno;", true).visitEnd();
        AnnotationVisitor d = m.visitAnnotationDefault();
        d.visit(null, Type.getType("Lx/Default;"));
        d.visitEnd();
        m.visitEnd();
        RecordComponentVisitor rc = w.visitRecordComponent("r", "Lx/Component;", null);
        rc.visitAnnotation("Lx/ComponentAnno;", true).visitEnd();
        rc.visitEnd();
        assertFound(w, "x/Anno", "x/Enum", "x/ClassValue", "x/Nested", "x/InArray", "x/TypeAnno", "x/FieldAnno",
                "x/ParamAnno", "x/Default", "x/Component", "x/ComponentAnno");
    }

    @Test
    void bootstrapMethodsAndDynamicConstants() {
        ClassWriter w = cls();
        MethodVisitor m = w.visitMethod(Opcodes.ACC_STATIC, "m", "()V", null, null);
        m.visitCode();
        Handle bsm = new Handle(Opcodes.H_INVOKESTATIC, "x/Bootstrap", "bsm",
                "(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;Ljava/lang/invoke/MethodType;"
                        + "[Ljava/lang/Object;)Ljava/lang/invoke/CallSite;", false);
        m.visitInvokeDynamicInsn("run", "()Lx/IndyResult;", bsm, Type.getType("Lx/BsmTypeArg;"),
                new Handle(Opcodes.H_INVOKEVIRTUAL, "x/HandleArgOwner", "h", "(Lx/HandleArgParam;)V", false),
                Type.getMethodType("(Lx/MethodTypeArg;)V"));
        m.visitInsn(Opcodes.POP);
        Handle condyBsm = new Handle(Opcodes.H_INVOKESTATIC, "x/CondyBootstrap", "c",
                "(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;Ljava/lang/Class;)Ljava/lang/Object;", false);
        m.visitLdcInsn(new ConstantDynamic("k", "Lx/CondyType;", condyBsm, Type.getType("Lx/CondyArg;")));
        m.visitInsn(Opcodes.POP);
        m.visitInsn(Opcodes.RETURN);
        m.visitMaxs(2, 0);
        m.visitEnd();
        w.visitEnd();
        Set<String> r = ClassReferences.of(w.toByteArray());
        for (String n : List.of("x/Bootstrap", "x/IndyResult", "x/BsmTypeArg", "x/HandleArgOwner", "x/HandleArgParam",
                "x/MethodTypeArg", "x/CondyBootstrap", "x/CondyType", "x/CondyArg"))
            assertTrue(r.contains(n), n + " not in " + r);
    }

    @Test
    void codeLocalsAndExceptions() {
        ClassWriter w = cls();
        MethodVisitor m = w.visitMethod(Opcodes.ACC_STATIC, "m", "()V", null, new String[] {"x/Declared"});
        m.visitCode();
        Label start = new Label(), end = new Label(), handler = new Label();
        m.visitTryCatchBlock(start, end, handler, "x/Caught");
        m.visitLabel(start);
        m.visitInsn(Opcodes.ICONST_1);
        m.visitInsn(Opcodes.ICONST_1);
        m.visitMultiANewArrayInsn("[[Lx/MultiArray;", 2);
        m.visitVarInsn(Opcodes.ASTORE, 0);
        m.visitFieldInsn(Opcodes.GETSTATIC, "java/lang/System", "out", "Lx/FieldInsnType;");
        m.visitInsn(Opcodes.POP);
        m.visitLabel(end);
        m.visitInsn(Opcodes.RETURN);
        m.visitLabel(handler);
        m.visitInsn(Opcodes.RETURN);
        m.visitLocalVariable("v", "Lx/Local;", "Lx/Local<Lx/LocalArg;>;", start, end, 0);
        m.visitMaxs(2, 1);
        m.visitEnd();
        w.visitEnd();
        Set<String> r = ClassReferences.of(w.toByteArray());
        for (String n : List.of("x/Declared", "x/Caught", "x/MultiArray", "x/FieldInsnType", "x/Local", "x/LocalArg"))
            assertTrue(r.contains(n), n + " not in " + r);
    }

    @Test
    void constantPoolClassesStillCount() {
        ClassWriter w = cls();
        MethodVisitor m = w.visitMethod(Opcodes.ACC_STATIC, "m", "()V", null, null);
        m.visitCode();
        m.visitTypeInsn(Opcodes.NEW, "x/New");
        m.visitInsn(Opcodes.POP);
        m.visitInsn(Opcodes.RETURN);
        m.visitMaxs(1, 0);
        m.visitEnd();
        Set<String> r = refs(w);
        assertTrue(r.containsAll(List.of("x/New", "java/lang/Object", "p/C")), r.toString());
    }

    @Test
    void unreadableBytesAreRefused() {
        assertThrows(RuntimeException.class, () -> ClassReferences.of(new byte[] {(byte) 0xCA, (byte) 0xFE, 1, 2}));
    }
}
