package dev.arus.compiler;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Set;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ConstantDynamic;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.RecordComponentVisitor;
import org.objectweb.asm.Type;
import org.objectweb.asm.TypePath;
import org.objectweb.asm.signature.SignatureReader;
import org.objectweb.asm.signature.SignatureVisitor;

/**
 * Every class a class file refers to, for the plugin JAR check ({@link PluginJar}), read with ASM without loading
 * the class. A class can name another without a {@code CONSTANT_Class} entry: in a field or method descriptor, a
 * generic signature, an annotation (its type, an enum constant, a class value), a type annotation, a local variable,
 * a stack map frame, or a bootstrap method of {@code invokedynamic} or a dynamic constant with its arguments. So both
 * are read: the constant pool ({@code Class}, {@code MethodType}, {@code NameAndType} descriptors) and a full visit
 * of the class (header, fields, methods, code, record components, nest and permitted subclasses, attributes).
 *
 * Names are internal names ({@code java/lang/String}); array types are unwrapped to their element class and primitive
 * types are left out.
 */
public final class ClassReferences {
    private ClassReferences() {}

    private static final int API = Opcodes.ASM9;
    private static final int CONSTANT_CLASS = 7, CONSTANT_NAME_AND_TYPE = 12, CONSTANT_METHOD_TYPE = 16;

    /** @throws IllegalArgumentException when the bytes are not a class file ASM can read */
    public static Set<String> of(byte[] classFile) {
        ClassReader cr = new ClassReader(classFile);
        Collector c = new Collector();
        constantPool(cr, c);
        cr.accept(c.classVisitor(), 0);
        return c.out;
    }

    private static void constantPool(ClassReader cr, Collector c) {
        char[] buf = new char[cr.getMaxStringLength()];
        for (int i = 1; i < cr.getItemCount(); i++) {
            int offset = cr.getItem(i);
            if (offset == 0) continue;   // second slot of a long or double
            switch (cr.readByte(offset - 1)) {
                case CONSTANT_CLASS -> c.internalName(cr.readUTF8(offset, buf));
                case CONSTANT_METHOD_TYPE -> c.descriptor(cr.readUTF8(offset, buf));
                case CONSTANT_NAME_AND_TYPE -> c.descriptor(cr.readUTF8(offset + 2, buf));
                default -> { }
            }
        }
    }

    private static final class Collector {
        final Set<String> out = new LinkedHashSet<>();

        /** An internal name, or an array descriptor where the class file allows one ({@code [Ljava/lang/String;}). */
        void internalName(String name) {
            if (name == null || name.isEmpty()) return;
            if (name.charAt(0) == '[') descriptor(name);
            else out.add(name);
        }

        void descriptor(String desc) {
            if (desc == null || desc.isEmpty()) return;
            try {
                type(desc.charAt(0) == '(' ? Type.getMethodType(desc) : Type.getType(desc));
            } catch (RuntimeException e) {
                // a NameAndType of a field may hold a descriptor ASM rejects only in broken class files; the visit below
                // reads the same member again
            }
        }

        void type(Type t) {
            switch (t.getSort()) {
                case Type.OBJECT -> out.add(t.getInternalName());
                case Type.ARRAY -> type(t.getElementType());
                case Type.METHOD -> {
                    for (Type a : t.getArgumentTypes()) type(a);
                    type(t.getReturnType());
                }
                default -> { }
            }
        }

        void signature(String signature) {
            if (signature == null) return;
            new SignatureReader(signature).accept(new SignatureVisitor(API) {
                // the class type being read; nested type arguments push their own
                final Deque<String> classes = new ArrayDeque<>();

                @Override public void visitClassType(String name) {
                    classes.push(name);
                    out.add(name);
                }

                @Override public void visitInnerClassType(String name) {
                    String inner = classes.pop() + "$" + name;
                    classes.push(inner);
                    out.add(inner);
                }

                @Override public void visitEnd() {
                    if (!classes.isEmpty()) classes.pop();
                }
            });
        }

        /** A constant of ldc, a bootstrap argument, an annotation value. */
        void constant(Object v) {
            if (v instanceof Type t) type(t);
            else if (v instanceof Handle h) handle(h);
            else if (v instanceof ConstantDynamic cd) {
                descriptor(cd.getDescriptor());
                handle(cd.getBootstrapMethod());
                for (int i = 0; i < cd.getBootstrapMethodArgumentCount(); i++) constant(cd.getBootstrapMethodArgument(i));
            }
        }

        void handle(Handle h) {
            internalName(h.getOwner());
            descriptor(h.getDesc());
        }

        /** Types of a stack map frame: internal names; primitives and uninitialized slots are Integer or Label. */
        void frame(Object[] slots) {
            if (slots == null) return;
            for (Object s : slots) if (s instanceof String name) internalName(name);
        }

        AnnotationVisitor annotation(String desc) {
            descriptor(desc);
            return annotationVisitor();
        }

        AnnotationVisitor annotationVisitor() {
            return new AnnotationVisitor(API) {
                @Override public void visit(String name, Object value) { constant(value); }

                @Override public void visitEnum(String name, String desc, String value) { descriptor(desc); }

                @Override public AnnotationVisitor visitAnnotation(String name, String desc) { return annotation(desc); }

                @Override public AnnotationVisitor visitArray(String name) { return this; }
            };
        }

        ClassVisitor classVisitor() {
            return new ClassVisitor(API) {
                @Override
                public void visit(int version, int access, String name, String signature, String superName, String[] interfaces) {
                    internalName(superName);
                    if (interfaces != null) for (String i : interfaces) internalName(i);
                    signature(signature);
                }

                @Override public void visitOuterClass(String owner, String name, String desc) {
                    internalName(owner);
                    descriptor(desc);
                }

                @Override public void visitNestHost(String nestHost) { internalName(nestHost); }

                @Override public void visitNestMember(String nestMember) { internalName(nestMember); }

                @Override public void visitPermittedSubclass(String permittedSubclass) { internalName(permittedSubclass); }

                @Override public void visitInnerClass(String name, String outerName, String innerName, int access) {
                    internalName(name);
                    internalName(outerName);
                }

                @Override public AnnotationVisitor visitAnnotation(String desc, boolean visible) { return annotation(desc); }

                @Override
                public AnnotationVisitor visitTypeAnnotation(int typeRef, TypePath typePath, String desc, boolean visible) {
                    return annotation(desc);
                }

                @Override
                public RecordComponentVisitor visitRecordComponent(String name, String desc, String signature) {
                    descriptor(desc);
                    signature(signature);
                    return new RecordComponentVisitor(API) {
                        @Override public AnnotationVisitor visitAnnotation(String d, boolean visible) { return annotation(d); }

                        @Override
                        public AnnotationVisitor visitTypeAnnotation(int typeRef, TypePath typePath, String d, boolean visible) {
                            return annotation(d);
                        }
                    };
                }

                @Override
                public FieldVisitor visitField(int access, String name, String desc, String signature, Object value) {
                    descriptor(desc);
                    signature(signature);
                    return new FieldVisitor(API) {
                        @Override public AnnotationVisitor visitAnnotation(String d, boolean visible) { return annotation(d); }

                        @Override
                        public AnnotationVisitor visitTypeAnnotation(int typeRef, TypePath typePath, String d, boolean visible) {
                            return annotation(d);
                        }
                    };
                }

                @Override
                public MethodVisitor visitMethod(int access, String name, String desc, String signature, String[] exceptions) {
                    descriptor(desc);
                    signature(signature);
                    if (exceptions != null) for (String e : exceptions) internalName(e);
                    return methodVisitor();
                }
            };
        }

        MethodVisitor methodVisitor() {
            return new MethodVisitor(API) {
                @Override public AnnotationVisitor visitAnnotationDefault() { return annotationVisitor(); }

                @Override public AnnotationVisitor visitAnnotation(String desc, boolean visible) { return annotation(desc); }

                @Override
                public AnnotationVisitor visitTypeAnnotation(int typeRef, TypePath typePath, String desc, boolean visible) {
                    return annotation(desc);
                }

                @Override
                public AnnotationVisitor visitParameterAnnotation(int parameter, String desc, boolean visible) {
                    return annotation(desc);
                }

                @Override
                public void visitFrame(int type, int numLocal, Object[] local, int numStack, Object[] stack) {
                    frame(local);
                    frame(stack);
                }

                @Override public void visitTypeInsn(int opcode, String type) { internalName(type); }

                @Override public void visitFieldInsn(int opcode, String owner, String name, String desc) {
                    internalName(owner);
                    descriptor(desc);
                }

                @Override
                public void visitMethodInsn(int opcode, String owner, String name, String desc, boolean isInterface) {
                    internalName(owner);
                    descriptor(desc);
                }

                @Override
                public void visitInvokeDynamicInsn(String name, String desc, Handle bsm, Object... bsmArgs) {
                    descriptor(desc);
                    handle(bsm);
                    for (Object a : bsmArgs) constant(a);
                }

                @Override public void visitLdcInsn(Object value) { constant(value); }

                @Override public void visitMultiANewArrayInsn(String desc, int numDimensions) { descriptor(desc); }

                @Override
                public AnnotationVisitor visitInsnAnnotation(int typeRef, TypePath typePath, String desc, boolean visible) {
                    return annotation(desc);
                }

                @Override public void visitTryCatchBlock(Label start, Label end, Label handler, String type) { internalName(type); }

                @Override
                public AnnotationVisitor visitTryCatchAnnotation(int typeRef, TypePath typePath, String desc, boolean visible) {
                    return annotation(desc);
                }

                @Override
                public void visitLocalVariable(String name, String desc, String signature, Label start, Label end, int index) {
                    descriptor(desc);
                    signature(signature);
                }

                @Override
                public AnnotationVisitor visitLocalVariableAnnotation(int typeRef, TypePath typePath, Label[] start, Label[] end,
                                                                      int[] index, String desc, boolean visible) {
                    return annotation(desc);
                }
            };
        }
    }
}
