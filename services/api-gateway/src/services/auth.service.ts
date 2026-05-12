import type { User } from "@prisma/client";
import { AppError } from "../lib/http-error.js";
import { hashPassword, verifyPassword } from "../lib/password.js";
import { userRepository } from "../repositories/user.repository.js";
import type { LoginBody, SignupBody } from "../schemas/auth.schema.js";

export class AuthService {
  async signup(body: SignupBody): Promise<User> {
    const email = body.email.toLowerCase();
    const existing = await userRepository.findByEmail(email);
    if (existing) {
      throw new AppError("Email already registered", 409, "EMAIL_IN_USE");
    }
    const passwordHash = await hashPassword(body.password);
    return userRepository.create({
      email,
      passwordHash,
      name: body.name ?? null,
    });
  }

  async login(body: LoginBody): Promise<User> {
    const email = body.email.toLowerCase();
    const user = await userRepository.findByEmail(email);
    if (!user) {
      throw new AppError("Invalid email or password", 401, "INVALID_CREDENTIALS");
    }
    const ok = await verifyPassword(body.password, user.passwordHash);
    if (!ok) {
      throw new AppError("Invalid email or password", 401, "INVALID_CREDENTIALS");
    }
    return user;
  }

  async getProfile(userId: string): Promise<User> {
    const user = await userRepository.findById(userId);
    if (!user) {
      throw new AppError("User not found", 404, "USER_NOT_FOUND");
    }
    return user;
  }
}

export const authService = new AuthService();
